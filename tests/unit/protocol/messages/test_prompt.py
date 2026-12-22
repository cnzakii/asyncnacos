import json

import msgspec
import pytest

from asyncnacos.protocol.codec import decode
from asyncnacos.protocol.messages.base import message_type
from asyncnacos.protocol.messages.prompt import (
    PromptInfo,
    PromptVariableInfo,
    QueryPromptRequest,
    QueryPromptResponse,
)
from asyncnacos.protocol.payload import encode_payload


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        pytest.param(
            QueryPromptRequest(request_id="1", namespace_id="public", prompt_key="tr", version="1.0.0"),
            {"requestId": "1", "namespaceId": "public", "promptKey": "tr", "version": "1.0.0"},
            id="version",
        ),
        pytest.param(
            QueryPromptRequest(namespace_id="public", prompt_key="tr", label="prod"),
            {"namespaceId": "public", "promptKey": "tr", "label": "prod"},
            id="label",
        ),
    ],
)
def test_message_encodes_to_the_json_the_server_reads(message: QueryPromptRequest, expected):
    assert json.loads(msgspec.json.encode(message)) == expected
    assert message_type(type(message).__name__) is type(message)


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        pytest.param(
            # What a 3.3.1 server answered, which leaves out the fields that are null.
            {
                "resultCode": 200,
                "errorCode": 0,
                "promptInfo": {
                    "promptKey": "tr",
                    "version": "1.0.0",
                    "template": "Hi {{name}} to {{lang}}",
                    "md5": "6497042c34e6c7d81202c5c7032d8f35",
                    "variables": [{"name": "name", "description": "who"}, {"name": "lang", "defaultValue": "en"}],
                },
                "success": True,
            },
            QueryPromptResponse(
                prompt_info=PromptInfo(
                    prompt_key="tr",
                    version="1.0.0",
                    template="Hi {{name}} to {{lang}}",
                    variables=[
                        PromptVariableInfo(name="name", description="who"),
                        PromptVariableInfo(name="lang", default_value="en"),
                    ],
                )
            ),
            id="found",
        ),
        pytest.param(
            {"resultCode": 500, "errorCode": 404, "message": "Prompt not found: tr", "success": False},
            QueryPromptResponse(result_code=500, error_code=404, message="Prompt not found: tr"),
            id="not-found",
        ),
    ],
)
def test_message_decodes_the_json_the_java_server_writes(body, expected):
    data = encode_payload("QueryPromptResponse", json.dumps(body).encode())

    assert decode(data) == (expected, {})
