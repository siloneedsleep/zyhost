import unittest
from datetime import datetime, timezone

from presence_engine import (
    AutoPresenceEngine,
    parse_discord_emoji,
    resolve_scheduled_config_id,
)


class TestAutoPresenceEngine(unittest.TestCase):
    def test_emoji_parser_unicode_and_custom(self) -> None:
        self.assertEqual(parse_discord_emoji("🌙"), {"name": "🌙"})
        self.assertEqual(
            parse_discord_emoji("<:moonys:123456789012345678>"),
            {"id": "123456789012345678", "name": "moonys", "animated": False},
        )
        self.assertEqual(
            parse_discord_emoji("<a:sparkle:123456789012345678>"),
            {"id": "123456789012345678", "name": "sparkle", "animated": True},
        )
        self.assertIsNone(parse_discord_emoji("   "))

    def test_daily_schedule_and_midnight_wrap(self) -> None:
        sched = {
            "repeat": "daily",
            "timezone": "Asia/Ho_Chi_Minh",
            "daily_slots": [
                {"id": "s1", "time": "08:00", "config_id": "morning"},
                {"id": "s2", "time": "22:00", "config_id": "night"},
            ],
            "weekly_slots": {},
        }
        # 09:30 UTC+7 = 02:30 UTC -> morning
        self.assertEqual(
            resolve_scheduled_config_id(sched, datetime(2026, 6, 1, 2, 30, tzinfo=timezone.utc)),
            "morning",
        )
        # 03:00 UTC+7 = 20:00 UTC prev day -> wraps to previous day's last slot ("night")
        self.assertEqual(
            resolve_scheduled_config_id(sched, datetime(2026, 5, 31, 20, 0, tzinfo=timezone.utc)),
            "night",
        )

    def test_simultaneous_custom_status_and_rich_presence_loop(self) -> None:
        eng = AutoPresenceEngine()
        eng.configure(
            {
                "rich_mode": "loop",
                "rich_static_id": "r1",
                "rich_rotation_seconds": 30,
                "rich_slots": [
                    {
                        "id": "r1",
                        "config_name": "Slot 1",
                        "activity_type": 0,
                        "name": "Furicord",
                        "details": "Line 1",
                        "state": "Line 2",
                        "party_size": 2,
                        "party_max": 4,
                        "status_display_type": 2,
                        "platform": "desktop",
                        "buttons": [{"label": "Web", "url": "https://siloneedsleep.xyz"}],
                        "timestamp_mode": "elapsed",
                        "start_offset_seconds": 60,
                    },
                    {
                        "id": "r2",
                        "config_name": "Slot 2",
                        "activity_type": 2,
                        "name": "Spotify",
                        "details": "Song A",
                        "state": "Artist B",
                        "timestamp_mode": "countdown",
                        "end_offset_seconds": 180,
                        "timestamp_repeat": True,
                    },
                ],
                "rich_schedule": {"repeat": "daily", "timezone": "UTC", "daily_slots": []},
                "status_mode": "static",
                "status_static_id": "st1",
                "status_rotation_seconds": 60,
                "status_slots": [
                    {
                        "id": "st1",
                        "config_name": "Night",
                        "text": "Treo 24/7",
                        "emoji": "🌙",
                        "online_status": "dnd",
                    }
                ],
                "status_schedule": {"repeat": "daily", "timezone": "UTC", "daily_slots": []},
                "default_online_status": "online",
            }
        )

        changed1, r1, s1, st1 = eng.evaluate(now_ts=1000.0)
        self.assertTrue(changed1)
        self.assertEqual(st1, "dnd")
        self.assertEqual(r1["id"], "r1")
        self.assertEqual(s1["id"], "st1")

        payload = eng.build_gateway_payload(
            rich_slot=r1,
            status_slot=s1,
            online_status=st1,
            resolve_image=lambda raw, app: raw,
        )
        self.assertEqual(payload["status"], "dnd")
        self.assertEqual(len(payload["activities"]), 2)
        self.assertEqual(payload["activities"][0]["type"], 4)
        self.assertEqual(payload["activities"][0]["emoji"], {"name": "🌙"})
        self.assertEqual(payload["activities"][1]["type"], 0)
        self.assertEqual(payload["activities"][1]["party"]["size"], [2, 4])
        self.assertEqual(payload["activities"][1]["status_display_type"], 2)

        # Rotate after 31s -> switches to r2
        changed2, r2, _, _ = eng.evaluate(now_ts=1031.0)
        self.assertTrue(changed2)
        self.assertEqual(r2["id"], "r2")


if __name__ == "__main__":
    unittest.main()
