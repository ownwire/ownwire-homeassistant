"""Constants for the LifeBridge integration."""

DOMAIN = "lifebridge"

# Fired by the LifeBridge iPhone app through its mobile_app webhook.
EVENT_STATISTICS = "lifebridge_statistics"

# Only devices registered by the LifeBridge app may write statistics.
LIFEBRIDGE_APP_ID = "app.lifebridge.ios"

# The lifebridge.notify action, and the events fired as a notification moves along.
SERVICE_NOTIFY = "notify"
EVENT_NOTIFICATION_STATUS = "lifebridge_notification_status"
EVENT_NOTIFICATION_ACTION = "lifebridge_notification_action"
