# Security policy

## Reporting a vulnerability

Please report security problems privately, using GitHub's **Report a vulnerability** button on this repository's Security tab, not a public issue. You'll get a reply within 7 days. A fix is released as soon as it is ready, and you'll be credited unless you'd rather not be.

## Supported versions

Only the latest release receives security fixes. HACS offers updates automatically.

## What this integration does with your data

- It runs entirely inside your own Home Assistant. It contacts no server outside your home and contains no analytics.
- The Ownwire iPhone app talks to it through Home Assistant's own `mobile_app` webhook. Each phone gets its own signed channel: every request carries an HMAC signature and timestamp, and a request seen twice is refused.
- Each phone's device ID is bound to the registration (and app installation) that claimed it, so another phone or script using the same Home Assistant account cannot read its notifications, press its buttons or write its history.
- Limits: a Home Assistant administrator can read everything this integration stores, as with any integration. Home Assistant replaces a mobile app registration that reuses an existing device ID, so someone who already has your Home Assistant credentials and copies a device ID can disconnect that iPhone (it reconnects from the app); they still cannot read or answer its notifications.
- Notifications wait in Home Assistant's own storage (`.storage/lifebridge.inbox`) until the phone collects them, up to 200 per phone, and are removed when they expire.
- Notification buttons run with the permissions of the Home Assistant user who connected the phone, and each one runs at most once.
- Health readings arrive as ordinary sensors and long-term statistics, stored by Home Assistant's recorder like any other sensor.

## Scope

In scope: the code in this repository. Home Assistant itself, HACS and the iPhone app have their own channels. Report app issues through the App Store support link.
