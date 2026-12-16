# Changelog

Versions follow [semantic versioning](https://semver.org): a **major** version changes how the phone and Home Assistant talk to each other, so both need updating; a **minor** version adds features; a **patch** fixes bugs.

## 0.11.0

A security update for iPhones that reach Home Assistant at a plain `http://` address on the home network. Update the app to 1.0.6 as well; an older app keeps working as before (channel protocol 9).

- **Security:** the iPhone's Mobile App webhook address is in the URL of every request. Ownwire registered without Mobile App's encryption, and Mobile App accepts commands to an unencrypted registration's address alone (running actions and reading states among them), so on a plain-HTTP address anyone able to watch the network traffic could use it. Ownwire's own channel key was also derived from that address. With app 1.0.6, the integration switches on Mobile App encryption for each iPhone the first time it checks in, without signing in again: Home Assistant then refuses any webhook call not sealed with the registration's secret, and Ownwire's channel is signed with a key made from that secret.
- An encryption reply lost on the way is answered again with the same secret until the iPhone first uses it, so a dropped connection never leaves an iPhone locked out.
- Not protected: someone already watching the network at the moment of signing in, or of the switch to encryption. Over Tailscale or HTTPS, traffic is encrypted anyway.

## 0.10.1

A security fix for Home Assistant 2026.12, and reliability fixes. No app update needed, and nothing you have stored changes. **Update if you run Home Assistant 2026.12 or later.**

- **Security (Home Assistant 2026.12):** since 2026.12, an app that registers again with the same device ID updates the existing Mobile App registration in place instead of adding a new one. On 0.10.0 that let a registration copying an iPhone's device ID (another user on the same Home Assistant) take over that iPhone's Ownwire identity: read its notifications, press their buttons and write its history. Each iPhone is now bound to its registration *and* that registration's webhook, so a takeover must prove it is the same app installation. A copy cannot, and is refused; the genuine iPhone registering again keeps working.
- A watched entity now wakes a waiting iPhone straight away. The wake-up ran in a worker thread, which asyncio does not allow, so it could be late or lost.
- History imports wait for one another properly: checking an imported batch, and writing it again if the check fails, now hold the same lock as the import. A write the database had not run yet (during a backup or an upgrade, say) is now waited for before the next import reads the same hours.
- Large history requests (up to 4 MB) are decoded and checked in a worker thread instead of on Home Assistant's event loop, which could pause Home Assistant for around a second on a Raspberry Pi.
- Removing or reloading the integration waits for a history import in progress, so its receipt is kept.
- The `lifebridge.notify` and `lifebridge.release_device` actions stay registered when the integration is reloaded; `release_device` is registered as an administrator action.
- New tests run the integration inside a real Home Assistant with its real database.

## 0.10.0

History for more Health data. Update the app as well to get this; an older app keeps working as before (channel protocol 8).

- Hour-by-hour history for sleeping wrist temperature, time in daylight, environmental and headphone sound levels, walking steadiness, AFib History and State of Mind (as pleasantness, 0 to 100 %).
- Nothing else changes: existing history and sensors are untouched.

## 0.9.0

History imports keep going while the phone is locked. Update the app as well to get this; an older app keeps working as before (channel protocol 7).

- A history group may arrive up to six hours after the phone signed it: the app hands it to iOS's background uploader, which can hold it back. Only history groups get the longer time, and they have their own replay memory of that length. Everything else is still refused after five minutes.
- A group may carry up to 500 batches (was 25), still under 4 MB.

## 0.8.2

Much faster history storage, with no app update needed.

- Each history batch is stored with one read and one bulk write in Home Assistant's statistics database, instead of Home Assistant's import looking up and writing every hour on its own (about three seconds per batch on a real install).
- Same promises: a batch is confirmed only after its hours read back as sent. If the fast write fails or doesn't read back, the batch is written again through Home Assistant's own import.

## 0.8.0

Much faster history imports. Update the app as well to get the speed; an older app keeps working as before (channel protocol 6).

- **History in groups:** the app sends up to 25 history batches in one request. Home Assistant checks one signature and saves its receipts once per group, instead of twice for every batch, which is what made a years-long import take hours.
- Same promises as before: each batch is confirmed only after its hours are stored and read back, an item's batches are stored in order, and a batch that fails holds back only its own item.

## 0.7.1

Faster history imports. No change to what is stored, and nothing else to update.

- Each history batch now reads only the one stored hour on either side of it, instead of every hour from the batch up to today. With years of history already stored, that read took seconds per batch, twice over.

## 0.7.0

Sleep, workouts and more history. Works with every Ownwire app that speaks protocol 3 or later. Update the app as well for the new data; an older app keeps working as before (channel protocol 5).

- **Sleep history:** hours asleep, in bed and in each stage, per hour, back-dated into statistics. Each night comes from one source, so an iPhone and a Watch never double it.
- **Workout history:** workout minutes per hour.
- **More history:** blood glucose (hourly mean, minimum and maximum), dietary energy, protein, carbohydrates and fat, and mindful minutes.
- The channel now says it speaks protocol 5. The app sends the new metrics only to protocol 5 or later, so an older integration is never sent a batch it would refuse.
- Unchanged: existing statistics, receipts, notifications and diagnostics.

New in the app, needing no integration: a `lifebridge_workout` event for each new workout; a "Woke Up" sensor and `lifebridge_woke_up` event; and "Waiting to Send" and "History Import" sensors that show whether the phone's data is getting through.

**To update:** in HACS select **Update** and restart Home Assistant. Nothing needs reconfiguring and nothing is lost. Going back to 0.6.0 is possible: sleep, workout and new-metric statistics already imported stay, and the app stops sending more of them.

## 0.6.0

Resilience. Works with Ownwire app builds that speak protocol 3; update both for the new answers below (channel protocol 4).

- Replay protection can no longer be exhausted by ordinary use. Entries are kept exactly as long as a request could still be replayed, with a fair share per phone; when the store is genuinely full Home Assistant answers `busy` (503, with `Retry-After`) and the phone waits, instead of being refused for good. Requests that predate what has been forgotten are refused as `stale`.
- A damaged or missing replay store no longer means starting with an empty one: for five minutes after such a load, requests signed before the load are refused and the phone re-signs them by itself. Clock changes on either side are handled conservatively.
- A crash or retry no longer imports a batch twice or leaves it half applied once the retry finishes. This is not an atomic commit: between a crash and the phone's retry, statistics can briefly show a partly applied batch. Each batch's intent is written before anything is imported, the stored hours are read back and checked before a receipt is given, and a receipt is never given before it is saved. A crash between rewriting hours and moving later running sums is healed on the retry (0.5.0 left a step in the running sum).
- The read-back check before a receipt is repeated up to four times, waiting for the recorder between reads, so a commit that becomes visible a moment late no longer withholds the receipt (the phone used to retry the batch, harmlessly). Each failed read is logged with counts only.
- An iPhone still running an app too old to confirm imports raises a Repairs notice, "Update Ownwire on …". Its history is still accepted; the notice clears once confirmed history arrives.
- A batch ID reused for different content is refused (`batch_conflict`, 409); the app re-sends that content under a new ID in the same place in its queue.
- When Home Assistant cannot save (for example a full disk), it answers `storage_unavailable` (503) and changes nothing; the phone keeps the data and retries.
- A notification button press is recorded before its action runs, so a crash in between cannot run it twice.
- Download diagnostics: counts only (replay store size, refusals, receipts pending), no signatures, device IDs or health values. Per phone, under a salted hash, it also says how many history batches were committed for each metric, how many reached back more than three days, and when the latest of each was committed, so an administrator can confirm that an import reached Home Assistant.

**To update:** in HACS select **Update**, restart Home Assistant, and update the Ownwire app from the App Store. Nothing needs reconfiguring and nothing is lost. Going back to 0.5.0 is possible but not recommended: notifications and history keep working, but the protections above are lost.

## 0.5.0

Data integrity and recovery. Works with older Ownwire app builds; update both to get receipted history.

- History batches are confirmed (channel protocol 3). The app counts a batch as synced only when this integration says it imported that batch. A refused batch is reported, never silently dropped; a retried batch is not imported twice.
- Replay protection survives restarts. A signed request captured before Home Assistant restarts is still refused afterwards.
- When a copy of a phone's device ID is refused, a Repairs notice tells the administrator, and clears when the genuine phone is back.
- New administrator-only action `lifebridge.release_device` frees a device ID that was claimed by the wrong installation.
- Notifications waiting for a phone are kept when its registration is replaced or removed, and delivered when it reconnects.

## 0.4.0

Security and reliability. Works with Ownwire app builds that predate it; update both to get the protections below.

- Each iPhone's device ID is bound to the registration and installation that first claimed it. Another registration on the same account can no longer read its notifications, press its buttons, overwrite its history or take its device ID; such attempts are refused with `identity_conflict`.
- History from the app is signed with the phone's own channel key (channel protocol 2). Once a phone signs, unsigned history for it is refused.
- A signed request seen twice within ten minutes is refused as a replay.
- Pressing a notification button again while its action is still running reports "still running" instead of a second success.
- Known limit: Home Assistant itself replaces a mobile app registration that reuses an existing device ID, so a copied device ID can still disconnect the genuine iPhone until it reconnects. See SECURITY.md.

## 0.3.0

First release (not published).

- Sensors for the Health and device data you choose in the Ownwire app, with hourly history in Home Assistant's long-term statistics.
- `lifebridge.notify`: send a notification to an iPhone, optionally with buttons that run a Home Assistant action, at most once.
- Notification status events (`lifebridge_notification_status`): queued, delivered, displayed, actioned, expired undelivered, dropped because the inbox was full.
- Several iPhones in one home: notifications and history stay with the iPhone they belong to, even when everyone uses the same Home Assistant account. A `device:` name that matches more than one iPhone is refused rather than sent to all of them.
- Live entity values for the app's dashboard.
- Requires Home Assistant 2026.10 or later.
