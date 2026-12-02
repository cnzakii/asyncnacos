from asyncnacos.exceptions import ServerError


def test_repr_shows_the_message_and_the_codes() -> None:
    assert repr(ServerError("boom", code=500)) == "ServerError('boom', code=500, status=None)"
