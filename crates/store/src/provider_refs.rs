//! A provider's own, move-invariant id for a message (`messages.provider_ref`,
//! Gmail's `X-GM-MSGID` over IMAP), and where stored mail that left the
//! all-mail listing went.
//!
//! Gmail over IMAP lists Trash and Spam apart from All Mail, so a message
//! moved to either leaves All Mail under its old UID. Matching the ref in
//! the bin's listing keeps the row, and everything derived from it, under
//! the bin's place, label and flag. A message restored to All Mail comes
//! back under a new UID and takes over its row by the same ref.

use crate::message::record_location_labels_and_replace_tx;
use crate::{decode_id, encode_json};
use mxr_core::id::{AccountId, LabelId, MessageId};
use mxr_core::types::{BinFolder, BinListing, EventSource, MessageFlags, ProviderRef};
use std::collections::{HashMap, HashSet};

/// What placing a bin listing changed.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct BinPlacement {
    /// Messages whose labels or flags changed, for the search index.
    pub changed: Vec<MessageId>,
    /// Places to delete: the All Mail place of stored mail that left it,
    /// and bin places that are no longer listed. Deleting a place keeps a
    /// message that still has another one, and deletes the rest.
    pub gone: Vec<String>,
}

const BIN_FLAGS: MessageFlags = MessageFlags::TRASH.union(MessageFlags::SPAM);

impl super::Store {
    /// Gives a stored message the provider id it came back under.
    ///
    /// For each ref whose provider id the store does not hold yet, the row
    /// with that ref takes the provider id and drops the places it had: its
    /// old All Mail UID and any bin are stale once the message is listed in
    /// All Mail again. The upsert that follows then finds the row by
    /// provider id and updates it, labels and flags included, instead of
    /// adding a second one. Returns the rows it re-keyed.
    pub async fn rekey_by_provider_ref(
        &self,
        account_id: &AccountId,
        refs: &[ProviderRef],
    ) -> Result<Vec<MessageId>, sqlx::Error> {
        if refs.is_empty() {
            return Ok(Vec::new());
        }
        let account = account_id.as_str();
        let _cleanup = self.lock_message_cleanup().await;
        let mut tx = self.writer().begin_with("BEGIN IMMEDIATE").await?;
        let mut rekeyed = Vec::new();
        for r in refs {
            let held: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM messages WHERE account_id = ?1 AND provider_id = ?2)
                     OR EXISTS(SELECT 1 FROM message_provider_locations
                               WHERE account_id = ?1 AND provider_id = ?2)",
            )
            .bind(&account)
            .bind(&r.provider_id)
            .fetch_one(&mut *tx)
            .await?;
            if held {
                continue;
            }
            let row: Option<String> = sqlx::query_scalar(
                "SELECT id FROM messages WHERE account_id = ? AND provider_ref = ?
                 ORDER BY id LIMIT 1",
            )
            .bind(&account)
            .bind(&r.provider_ref)
            .fetch_optional(&mut *tx)
            .await?;
            let Some(id) = row else {
                continue;
            };
            sqlx::query("DELETE FROM message_provider_locations WHERE message_id = ?")
                .bind(&id)
                .execute(&mut *tx)
                .await?;
            sqlx::query("UPDATE messages SET provider_id = ? WHERE id = ?")
                .bind(&r.provider_id)
                .bind(&id)
                .execute(&mut *tx)
                .await?;
            rekeyed.push(decode_id(&id)?);
        }
        tx.commit().await?;
        Ok(rekeyed)
    }

    /// Stores each ref on the row that has its provider id.
    pub async fn set_provider_refs(
        &self,
        account_id: &AccountId,
        refs: &[ProviderRef],
    ) -> Result<u64, sqlx::Error> {
        let mut updated = 0;
        for chunk in refs.chunks(crate::SQLITE_BIND_CHUNK) {
            let mut tx = self.writer().begin_with("BEGIN IMMEDIATE").await?;
            for r in chunk {
                updated += sqlx::query(
                    "UPDATE messages SET provider_ref = ?1
                     WHERE account_id = ?2 AND provider_id = ?3 AND provider_ref IS NOT ?1",
                )
                .bind(&r.provider_ref)
                .bind(account_id.as_str())
                .bind(&r.provider_id)
                .execute(&mut *tx)
                .await?
                .rows_affected();
            }
            tx.commit().await?;
        }
        Ok(updated)
    }

    /// The ref stored on the row with this provider id, if any.
    pub async fn provider_ref_of(
        &self,
        account_id: &AccountId,
        provider_id: &str,
    ) -> Result<Option<String>, sqlx::Error> {
        sqlx::query_scalar::<_, Option<String>>(
            "SELECT provider_ref FROM messages WHERE account_id = ? AND provider_id = ?",
        )
        .bind(account_id.as_str())
        .bind(provider_id)
        .fetch_optional(self.reader())
        .await
        .map(Option::flatten)
    }

    /// Places stored mail by Trash and Spam, each listed in full.
    ///
    /// A row whose ref is in a bin gets a place there, with the labels the
    /// bin listed and the bin's flag. A row that left All Mail is reported
    /// gone by its All Mail place: deleting that place keeps the row if it
    /// now has a bin place, and deletes it if it is in neither bin. Bin
    /// places no longer listed are reported gone too, so a message moved
    /// out of a bin keeps the place it has elsewhere, or is deleted with its
    /// last one. A row without a ref is left alone: nothing says where it
    /// went, and only places of rows with a ref are reported gone. So is a
    /// row whose ref is in `returned`: it is back in All Mail, and the next
    /// batch fetches it. A bin place another row holds (a row from the
    /// folder sync, or a place from before the bin's UIDVALIDITY changed)
    /// is not handed over, and the row with the listed ref stays as it is:
    /// moving it there would give two rows one provider id.
    pub async fn place_in_bins(
        &self,
        account_id: &AccountId,
        bins: &BinListing,
        label_ids: &HashMap<String, LabelId>,
    ) -> Result<BinPlacement, sqlx::Error> {
        let account = account_id.as_str();
        let returned: HashSet<&str> = bins.returned.iter().map(String::as_str).collect();
        let listed: HashSet<&str> = bins
            .trash
            .entries
            .iter()
            .chain(&bins.spam.entries)
            .map(|entry| entry.provider_id.as_str())
            .collect();
        let mut placement = BinPlacement::default();
        let mut held: HashSet<&str> = HashSet::new();
        let _cleanup = self.lock_message_cleanup().await;
        let mut tx = self.writer().begin_with("BEGIN IMMEDIATE").await?;

        for (bin, flag) in [
            (&bins.trash, MessageFlags::TRASH),
            (&bins.spam, MessageFlags::SPAM),
        ] {
            for entry in &bin.entries {
                if returned.contains(entry.provider_ref.as_str()) {
                    continue;
                }
                let row: Option<(String, i64)> = sqlx::query_as(
                    "SELECT id, flags FROM messages WHERE account_id = ? AND provider_ref = ?
                     ORDER BY id LIMIT 1",
                )
                .bind(&account)
                .bind(&entry.provider_ref)
                .fetch_optional(&mut *tx)
                .await?;
                let Some((id, flags)) = row else {
                    continue;
                };
                let held_by_another: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM messages
                                   WHERE account_id = ?1 AND provider_id = ?2 AND id != ?3)
                         OR EXISTS(SELECT 1 FROM message_provider_locations
                                   WHERE account_id = ?1 AND provider_id = ?2 AND message_id != ?3)",
                )
                .bind(&account)
                .bind(&entry.provider_id)
                .bind(&id)
                .fetch_one(&mut *tx)
                .await?;
                if held_by_another {
                    held.insert(entry.provider_ref.as_str());
                    continue;
                }
                let message_id: MessageId = decode_id(&id)?;
                let mut labels: Vec<LabelId> = Vec::new();
                for provider_label in &entry.label_provider_ids {
                    if let Some(label_id) = label_ids.get(provider_label) {
                        if !labels.contains(label_id) {
                            labels.push(label_id.clone());
                        }
                    }
                }
                let encoded = encode_json(&labels)?;
                let same_place: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM message_provider_locations
                     WHERE account_id = ? AND provider_id = ? AND message_id = ?
                       AND label_ids_json = ?)",
                )
                .bind(&account)
                .bind(&entry.provider_id)
                .bind(&id)
                .bind(&encoded)
                .fetch_one(&mut *tx)
                .await?;
                if !same_place {
                    record_location_labels_and_replace_tx(
                        &mut tx,
                        account_id,
                        &entry.provider_id,
                        &message_id,
                        &labels,
                        EventSource::Sync,
                    )
                    .await?;
                }
                let current = MessageFlags::from_bits_truncate(flags as u32);
                let wanted = current.difference(BIN_FLAGS).union(flag);
                if wanted != current {
                    sqlx::query("UPDATE messages SET flags = ? WHERE id = ?")
                        .bind(wanted.bits() as i64)
                        .bind(&id)
                        .execute(&mut *tx)
                        .await?;
                }
                if !same_place || wanted != current {
                    placement.changed.push(message_id);
                }
            }
        }

        for provider_id in &bins.left {
            let provider_ref: Option<Option<String>> = sqlx::query_scalar(
                "SELECT provider_ref FROM messages WHERE account_id = ?1 AND provider_id = ?2
                 UNION ALL
                 SELECT m.provider_ref FROM message_provider_locations l
                 JOIN messages m ON m.id = l.message_id
                 WHERE l.account_id = ?1 AND l.provider_id = ?2
                 LIMIT 1",
            )
            .bind(&account)
            .bind(provider_id)
            .fetch_optional(&mut *tx)
            .await?;
            if let Some(Some(provider_ref)) = provider_ref {
                let provider_ref = provider_ref.as_str();
                if !returned.contains(provider_ref) && !held.contains(provider_ref) {
                    placement.gone.push(provider_id.clone());
                }
            }
        }

        for bin in [&bins.trash, &bins.spam] {
            for (provider_id, provider_ref) in bin_places_tx(&mut tx, &account, bin).await? {
                let came_back = provider_ref
                    .as_deref()
                    .is_some_and(|provider_ref| returned.contains(provider_ref));
                if !listed.contains(provider_id.as_str()) && !came_back {
                    placement.gone.push(provider_id);
                }
            }
        }

        tx.commit().await?;
        if !held.is_empty() {
            tracing::warn!(
                account_id = %account_id,
                held = held.len(),
                "Gmail Trash or Spam places held by other rows; left those messages where they were"
            );
        }
        Ok(placement)
    }
}

/// Stored places in one bin of rows with a ref, with that ref.
async fn bin_places_tx(
    conn: &mut sqlx::SqliteConnection,
    account: &str,
    bin: &BinFolder,
) -> Result<Vec<(String, Option<String>)>, sqlx::Error> {
    sqlx::query_as(
        "SELECT l.provider_id, m.provider_ref
         FROM message_provider_locations l
         JOIN messages m ON m.id = l.message_id
         WHERE l.account_id = ?1
           AND m.provider_ref IS NOT NULL
           AND substr(l.provider_id, 1, length(?2) + 1) = ?2 || ':'",
    )
    .bind(account)
    .bind(&bin.folder)
    .fetch_all(&mut *conn)
    .await
}
