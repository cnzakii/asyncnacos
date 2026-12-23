import pytest

from asyncnacos.exceptions import AuthError, ProtocolError, ServerError, UnavailableError, UnsupportedError
from asyncnacos.protocol.messages.config import ConfigQueryRequest, ConfigQueryResponse
from asyncnacos.protocol.messages.connection import ErrorResponse, HealthCheckResponse
from asyncnacos.transport.rpc import check_response


def test_checked_returns_a_successful_response_of_the_named_type() -> None:
    response = ConfigQueryResponse(content="x")

    assert check_response(ConfigQueryRequest(), response) is response


def test_checked_raises_auth_error_for_error_code_403() -> None:
    with pytest.raises(AuthError, match="no right") as caught:
        check_response(ConfigQueryRequest(), ErrorResponse(result_code=500, error_code=403, message="no right"))

    assert caught.value.code == 403


@pytest.mark.parametrize(
    "response",
    [
        pytest.param(ConfigQueryResponse(result_code=500, error_code=300, message="config data not exist"), id="typed"),
        pytest.param(ErrorResponse(result_code=500, error_code=300, message="config data not exist"), id="error"),
    ],
)
def test_checked_raises_server_error_with_the_error_code(response) -> None:
    with pytest.raises(ServerError, match="config data not exist") as caught:
        check_response(ConfigQueryRequest(), response)

    assert (caught.value.code, caught.value.status) == (300, None)


def test_checked_raises_unsupported_for_a_request_the_server_has_no_handler_for() -> None:
    answer = ErrorResponse(result_code=500, error_code=302, message="RequestHandler Not Found")

    with pytest.raises(
        UnsupportedError, match="does not support ConfigQueryRequest: RequestHandler Not Found"
    ) as caught:
        check_response(ConfigQueryRequest(), answer)

    assert caught.value.code == 302


def test_checked_rejects_a_success_of_another_type() -> None:
    with pytest.raises(ProtocolError, match="ConfigQueryRequest was answered with a HealthCheckResponse"):
        check_response(ConfigQueryRequest(), HealthCheckResponse())


def test_checked_raises_unavailable_as_itself_for_a_busy_code_of_the_response_type() -> None:
    busy = ConfigQueryResponse(result_code=500, error_code=400, message="requested file is being modified")

    with pytest.raises(UnavailableError, match="being modified") as caught:
        check_response(ConfigQueryRequest(), busy)

    # The server did nothing, which the exception says by its type.
    assert (type(caught.value), caught.value.code) == (UnavailableError, 400)


def test_checked_raises_server_error_for_a_code_that_another_response_type_does_not_call_busy() -> None:
    with pytest.raises(ServerError) as caught:
        check_response(ConfigQueryRequest(), ErrorResponse(result_code=500, error_code=400, message="invalid"))

    assert caught.value.code == 400
