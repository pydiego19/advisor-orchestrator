from dagster import InitResourceContext


class NotificationService:
    async def notify_clickup(self, title: str, body: str) -> None:
        print(f"[CLICKUP] {title}: {body}")

    async def notify_user(self, recipient: str, message: str) -> None:
        print(f"[NOTIFY] {recipient}: {message}")


def notification_resource(_: InitResourceContext) -> NotificationService:
    return NotificationService()
