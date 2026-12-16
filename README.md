# Ownwire integration for Home Assistant

> Ownwire is an independent project. It is not made, endorsed or supported by the Home Assistant project, the Open Home Foundation or Nabu Casa. "Home Assistant" is used only to say what this integration works with.

**Version 0.11.0** · Home Assistant 2026.10 or later · works with the Ownwire app 1.0 and later.

Optional companion to the Ownwire iPhone app. The app sends sensors without it; this integration adds three things:

| | App alone | App + this integration |
|---|---|---|
| Sensors with today's totals and latest readings | ✅ | ✅ |
| Hour-by-hour Health history, including past months or years | — | ✅ |
| Late Apple Watch syncs and deleted samples corrected | — | ✅ (last 48 hours, automatically) |
| Notifications to the iPhone, with buttons that run an action once | — | ✅ |
| Live values of your entities inside the app | — | ✅ |

**Notifications** reach the phone within about a second while Ownwire is open. When it isn't, they wait in Home Assistant and are delivered the next time iOS runs Ownwire, which iOS decides. A notification that expires before then is reported as missed, both here (the `lifebridge_notification_status` event) and on the phone. For alerts that must reach a closed phone instantly, use Home Assistant's own Companion app alongside.

## Install with HACS

Connect the Ownwire app to Home Assistant first (the app walks you through it). Then:

1. In Home Assistant open **HACS**, select the **⋮** menu (top right) → **Custom repositories**.
2. Paste this repository's address, choose type **Integration**, and select **Add**.
3. Find **Ownwire** in HACS, open it and select **Download**.
4. Restart Home Assistant (**Settings → System → Restart**).
5. **Settings → Devices & Services → Add Integration**, search for **Ownwire**, and select **Submit**. There is nothing to configure.
6. In the Ownwire app go to **Settings → History → Check Again**. Notifications and live values switch on by themselves.

Requires Home Assistant 2026.10 or later, with the Recorder and Mobile App integrations (both are part of the default configuration). Only an administrator can add the integration.

### Without HACS

Copy the `custom_components/lifebridge` folder into your Home Assistant `config/custom_components/` folder, restart, and continue from step 5.

## Send a notification

```yaml
action: lifebridge.notify
data:
  title: Front door
  message: Unlocked for 5 minutes
  device: Sam's iPhone      # optional; default is every Ownwire iPhone (see "Several iPhones" below)
  tag: front_door           # a newer notification with the same tag replaces this one
  valid_for: 3600           # seconds; default one day
  actions:
    - id: lock
      title: Lock it
      perform:              # stays in Home Assistant; the phone never sees it
        action: lock.lock
        target:
          entity_id: lock.front_door
    - id: ignore
      title: Ignore
```

Each status change (queued, delivered, displayed, actioned, `expired_undelivered`, `dropped_inbox_full`) fires `lifebridge_notification_status`, without the message text, so automations can react. A button fires `lifebridge_notification_action`.

### Several iPhones in one home

Each person's iPhone is its own device in Home Assistant. Notifications, history and sensors are kept apart by device, even when everyone connected with the same Home Assistant account.

- In the action editor, pick the iPhones from the device list.
- In YAML, `device:` also accepts the iPhone's name as shown under **Mobile App**, including a name you gave it there. iOS 16 and later tell apps every phone is called "iPhone". Ownwire asks for a name when you connect, but if two phones share a name, a notification addressed to that name is **refused**, so one person's notification never reaches everyone's phone. Rename one of them under Settings → Devices & Services → Mobile App.

## Where the data appears

Under **Developer Tools → Statistics**, and in any Statistics Graph card, as statistics named after your iPhone, for example *Sam's iPhone Steps*. Their IDs look like `lifebridge:health_steps_3f2a91bc`.

These are separate from the app's sensors on purpose. A sensor's own statistics are compiled by Home Assistant from whenever values happened to arrive; these are built from Apple Health's hourly figures, so they are right even if the phone was offline, locked, or the Watch synced a day late.

- **Totals** (steps, distance, energy, exercise and stand minutes, flights, water) are stored as hourly amounts with a running sum, so "change over a day/week" works in graphs.
- **Readings** (heart rate, HRV, weight, blood oxygen, …) are stored as hourly mean, minimum and maximum.
- **Sleep** (from 0.7.0) is stored as hours asleep, in bed and in each stage per hour, so a day's sum is that day's sleep. Each night is resolved from one source, so an iPhone and a Watch never double it.
- **Workouts** (from 0.7.0) are stored as workout minutes per hour. Each new workout is also sent as a `lifebridge_workout` event (activity, start, end, duration, energy, distance), which needs no integration. Older workouts are never replayed as events.

## How it works, and what it trusts

The app sends history through the private webhook it already uses for sensors, as events of type `lifebridge_statistics`. This integration listens for those events and writes them with the recorder's statistics API. It opens no HTTP endpoint and stores no credentials.

Every batch is treated as untrusted input:

- It must have arrived through Mobile App's webhook, from a device registered by the Ownwire app, in the context of the user who registered that device.
- The metric must be one of the 22 in `metrics.json`, with exactly the expected unit and kind.
- At most 1,000 rows; each on a whole UTC hour, between 2014 and now; values finite, non-negative and bounded.

Rejected batches are logged with the reason, never the contents. The event type is excluded from the recorder so payloads are not copied into the events table.

Imports are idempotent: sending the same hours again changes nothing, and correcting an hour moves every later running total by the same amount so graphs never show a jump.

### Encryption

From 0.11.0 with the Ownwire app 1.0.6, the integration switches on Home Assistant's own Mobile App encryption for each iPhone, the first time that iPhone checks in. Nothing to do, and no need to sign in again.

This matters when the iPhone reaches Home Assistant at a plain `http://` address on your home network. The iPhone's webhook address is in every request, so anyone who can watch that traffic could otherwise use it: Mobile App accepts commands to an unencrypted registration's address alone, including running actions. With encryption on, Home Assistant refuses anything not sealed with a secret that crossed the network once and never appears in an address, and Ownwire's own requests are signed with a key made from that secret.

What it can't protect: someone already watching your network at the moment you sign in, or the moment encryption is switched on, could capture the secret, as they could capture the sign-in itself. History imports and notifications travel through Ownwire's own channel: on a plain `http://` address they are signed, so they can't be faked, but they are not encrypted, so someone watching could read them. Over Tailscale or HTTPS, traffic is encrypted anyway; that remains the recommendation.

**Once encryption is on, don't go back below 0.11.0.** An older integration can't check that iPhone's signature, so history imports and notifications stop (sensors keep updating, because Home Assistant itself handles their encryption). History waits on the iPhone and notifications wait in Home Assistant, and both go through once you update to 0.11.0 or later again.

## Updating

HACS shows an update when a new version is released. Select **Update**, then restart Home Assistant. Your history, notifications waiting for a phone, and each phone's connection are kept. Read the changelog first: when the first number of the version changes, update the iPhone app too.

## Troubleshooting

| What you see | What to do |
|---|---|
| **Ownwire isn't in the Add Integration list** | Home Assistant hasn't been restarted since the download. Restart it, then refresh the page. |
| **"Already configured"** when adding | It's already added: look under Settings → Devices & Services. One copy serves every iPhone. |
| **The app says the integration isn't installed** | Add it under Devices & Services (step 5), not only in HACS. Then in the app: Settings → History → Check Again. |
| **The app says the integration is too old** | In HACS open Ownwire, select **Update**, and restart Home Assistant. |
| **A Repairs notice, "Update Ownwire on …"** | That iPhone's app is out of date. Update it from the App Store. History is still accepted meanwhile. |
| **The app says another registration is using this iPhone's identity** | Settings → Devices & Services → **Mobile App**: delete iPhone entries you don't recognise or no longer use, then reconnect in the app. |
| **Notifications don't arrive while the app is closed** | Expected: iOS decides when Ownwire may run. They arrive when it next runs or when you open the app. |
| **A notification wasn't delivered** | Check the `lifebridge_notification_status` event: `expired_undelivered` means the phone didn't collect it before it expired; give it a longer `valid_for`. |

Logs never contain health values or message text. To share details with support, use **Download diagnostics** on the integration's page; it contains counts only, plus, for each phone (under a salted hash, never its name or ID), when history was last committed per metric.

## A new or replacement iPhone

Install Ownwire on the new iPhone and connect it. It appears as a new device under Mobile App, and history can be imported again from the app (imports never double-count). Delete the old iPhone under **Settings → Devices & Services → Mobile App** when you no longer need it; that also removes the notifications waiting for it.

## Removing

Delete the integration under **Settings → Devices & Services → Ownwire → ⋮ → Delete**. No restart is needed. Notifications and history stop at once; the app's sensors keep working, because they come from Mobile App.

- Statistics already imported stay until you remove them in **Developer Tools → Statistics**.
- The integration keeps its security records (which requests it has already seen, and receipts) so that adding it again later is safe. Notifications still waiting for a phone are delivered after you add it again, unless they have expired.
- To remove everything, delete the integration, remove it in HACS, restart, and delete the files whose names start with `lifebridge.` in your configuration's `.storage` folder.

Adding it again later follows step 5 above.

## Development

```bash
python3 -m pytest tests   # validation, sums and the notification channel; no Home Assistant needed
```

`metrics.json` lists the 22 metrics the app can send; the app's own tests fail if the two drift apart.


## Notifications: reference

Optional fields of `lifebridge.notify` besides those above: `urgent` (may sound during the phone's quiet hours if its owner allows). Up to four buttons.

**Events.** `lifebridge_notification_status` (`status`: queued, delivered, displayed, actioned, `expired_undelivered`, `dropped_inbox_full`) and `lifebridge_notification_action` (`action`, `outcome`: done or failed), each with `device_id`, `device_name`, `notification_id` and `tag`. Neither contains the message text.

**Trust model.** The app talks to a webhook whose address and signing key are derived from the secret that phone already shares with Home Assistant; every request is signed. The `perform` block never leaves Home Assistant: the phone can only ask for "button X of notification Y", once. It runs as the Home Assistant user who connected the phone. Notifications are stored in `.storage/lifebridge.inbox` (up to 200 per phone; finished ones are removed first) and are removed when the phone is deleted from Mobile App.
