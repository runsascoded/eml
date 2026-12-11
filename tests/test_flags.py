"""`eml flags`: read and starred state for messages that were pushed without it."""
from fake_imap import FakeMessage
from project import Project, message, project  # noqa: F401

ALL_MAIL = "[Gmail]/All Mail"


def test_only_adds_flags(project: Project):
    anonymous = message(5, message_id=False)
    source = [("Inbox", message(1), "\\Seen"), ("Inbox", message(2), "\\Seen \\Flagged \\Answered"), ("Inbox", message(3), ""), ("Sent", message(4), ""), ("Inbox", anonymous, "\\Seen")]
    for folder, raw, state in source:
        project.add(folder, raw, flags=state)
    project.index()
    on_gmail = [message(1), message(2), message(3), message(4), anonymous, message(6)]  # 6 isn't from the source
    project.server.folders[ALL_MAIL] = {n: FakeMessage(raw, {"\\Flagged"} if n == 1 else {"\\Seen"} if n == 3 else set()) for n, raw in enumerate(on_gmail, 1)}
    before = project.server.contents()
    dry = project.run("flags", "-n")
    after_dry = project.server.contents()
    real, again = project.run("flags"), project.run("flags")
    assert [dry.output.split("\n"), after_dry == before, real.output.split("\n"), again.output.split("\n"), [f for _, f in project.server.contents()[ALL_MAIL]]] == [
        [f"{ALL_MAIL}: 6 messages", "Would set \\Flagged on 1", "Would set \\Seen on 4", ""],
        True,
        [f"{ALL_MAIL}: 6 messages", "Set \\Flagged on 1", "Set \\Seen on 4", ""],
        [f"{ALL_MAIL}: 6 messages", "Nothing to change", ""],
        [["\\Flagged", "\\Seen"], ["\\Flagged", "\\Seen"], ["\\Seen"], ["\\Seen"], ["\\Seen"], []],
    ]


def test_indistinguishable_messages_get_only_the_flags_they_share(project: Project):
    twins = [message(1, message_id=False), message(1, message_id=False).replace(b"Body", b"Text")]
    project.add("Inbox", twins[0], flags="\\Seen")
    project.add("Inbox", twins[1], flags="")
    project.index()
    project.server.folders[ALL_MAIL] = {n: FakeMessage(raw) for n, raw in enumerate(twins, 1)}
    assert project.run("flags").output.split("\n") == [f"{ALL_MAIL}: 2 messages", "Nothing to change", ""]


def test_versions_of_a_message_keep_their_own_flags(project: Project):
    """Mail sent to a list comes back with the same Message-ID but more headers: read in Sent, unread in the inbox."""
    sent, returned = message(1), b"List-Id: <list.x.invalid>\r\n" + message(1)
    project.add("Sent", sent, flags="\\Seen")
    project.add("Inbox", returned, flags="")
    project.index()
    altered = b"X-Added: by the server\r\n" + message(1)  # neither version's size: only the flags they share
    project.server.folders[ALL_MAIL] = {n: FakeMessage(raw) for n, raw in enumerate([sent, returned, altered], 1)}
    result = project.run("flags")
    assert [result.output.split("\n"), [f for _, f in project.server.contents()[ALL_MAIL]]] == [
        [f"{ALL_MAIL}: 3 messages", "Set \\Seen on 1", ""],
        [["\\Seen"], [], []],
    ]
