import json
import unittest
from uuid import uuid4

from mobile_control_contract import InvalidMobileIntent, parse_mobile_intent


class MobileContractTests(unittest.TestCase):
    def frame(self, action="workers.list", **kw):
        return json.dumps({"id": str(uuid4()), "action": action, **kw}).encode()

    def test_read_only_intent(self):
        self.assertFalse(parse_mobile_intent(self.frame()).requires_authorization)

    def test_message_requires_auth_and_worker(self):
        frame = self.frame("sessions.message", worker="mac", session_id="s1",
                           payload={"text": "continue"})
        self.assertTrue(parse_mobile_intent(frame).requires_authorization)
        with self.assertRaises(InvalidMobileIntent):
            parse_mobile_intent(self.frame("sessions.message", session_id="s1", payload={"text": "x"}))

    def test_raw_machine_commands_fail_closed(self):
        for action in ("shell.exec", "file.write", "effect.run", "sessions.cancel"):
            with self.subTest(action=action), self.assertRaises(InvalidMobileIntent):
                parse_mobile_intent(self.frame(action))

    def test_reject_payload_escalation(self):
        with self.assertRaises(InvalidMobileIntent):
            parse_mobile_intent(self.frame("sessions.message", worker="mac", session_id="s1",
                                           payload={"text": "hi", "command": "rm -rf /"}))

    def test_approval_values(self):
        good = self.frame("approvals.respond", worker="mac", session_id="s1",
                          payload={"request_id": "req-1", "decision": "deny"})
        self.assertTrue(parse_mobile_intent(good).requires_authorization)
        with self.assertRaises(InvalidMobileIntent):
            parse_mobile_intent(self.frame("approvals.respond", worker="mac", session_id="s1",
                                           payload={"request_id": "req-1", "decision": "always"}))

    def test_bounded_frame(self):
        with self.assertRaises(InvalidMobileIntent):
            parse_mobile_intent(b"x" * 16385)

    def test_reject_identity_claims(self):
        with self.assertRaises(InvalidMobileIntent):
            parse_mobile_intent(self.frame(agent="admin", mandate="allow"))

    def test_no_raw_paths_in_session_creation(self):
        with self.assertRaises(InvalidMobileIntent):
            parse_mobile_intent(self.frame("sessions.create", worker="mac",
                                           payload={"cwd": "/root"}))
        self.assertTrue(parse_mobile_intent(
            self.frame("sessions.create", worker="mac", payload={"workspace_id": "workspace_1"})
        ).requires_authorization)


if __name__ == "__main__":
    unittest.main()
