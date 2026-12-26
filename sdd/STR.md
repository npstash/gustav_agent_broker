# System Test Report (STR) — Agent Broker

**SDD template version:** 2

## 1. Test run

| Item | Value |
| --- | --- |
| Commit | ab387d33242fdc56e571f4e1f96f8050073cd3c9 |
| Version of gustav-agent-broker-service | 0.1.4 |
| Version of gustav-agent-broker-client | 0.1.2 |
| Date of the test run | 2026-12-26 |

## 2. Results

| Test framework | Tests passed |
| --- | --- |
| pytest, `components/broker_service` | 174 |
| pytest, `components/client` | 164 |

### 2.1 Failed tests

None.

### 2.2 Expected failures

None.

### 2.3 Skipped tests

None.

## 3. Line coverage

| Scope | Line coverage |
| --- | --- |
| Project | 93 % |
| `components/broker_service/` | 89 % |
| `components/client/` | 97 % |
| `components/broker_service/src/gustav_agent_broker_service/__init__.py` | 100 % |
| `components/broker_service/src/gustav_agent_broker_service/__main__.py` | 0 % |
| `components/broker_service/src/gustav_agent_broker_service/agent_api.py` | 93 % |
| `components/broker_service/src/gustav_agent_broker_service/api.py` | 98 % |
| `components/broker_service/src/gustav_agent_broker_service/app.py` | 79 % |
| `components/broker_service/src/gustav_agent_broker_service/config.py` | 65 % |
| `components/broker_service/src/gustav_agent_broker_service/docker.py` | 95 % |
| `components/broker_service/src/gustav_agent_broker_service/errors.py` | 100 % |
| `components/broker_service/src/gustav_agent_broker_service/hostops.py` | 94 % |
| `components/broker_service/src/gustav_agent_broker_service/language.py` | 96 % |
| `components/broker_service/src/gustav_agent_broker_service/logs.py` | 46 % |
| `components/broker_service/src/gustav_agent_broker_service/opencode.py` | 93 % |
| `components/broker_service/src/gustav_agent_broker_service/provider.py` | 100 % |
| `components/broker_service/src/gustav_agent_broker_service/proxy.py` | 89 % |
| `components/broker_service/src/gustav_agent_broker_service/router.py` | 100 % |
| `components/broker_service/src/gustav_agent_broker_service/settings.py` | 95 % |
| `components/broker_service/src/gustav_agent_broker_service/streams.py` | 99 % |
| `components/broker_service/src/gustav_agent_broker_service/version.py` | 92 % |
| `components/client/src/gustav_agent_broker_client/__init__.py` | 100 % |
| `components/client/src/gustav_agent_broker_client/api.py` | 98 % |
| `components/client/src/gustav_agent_broker_client/client.py` | 98 % |
| `components/client/src/gustav_agent_broker_client/contract.py` | 96 % |
| `components/client/src/gustav_agent_broker_client/errors.py` | 100 % |
| `components/client/src/gustav_agent_broker_client/jsontypes.py` | 67 % |
| `components/client/src/gustav_agent_broker_client/messages.py` | 99 % |
| `components/client/src/gustav_agent_broker_client/models.py` | 96 % |
| `components/client/src/gustav_agent_broker_client/sse.py` | 100 % |
| `components/client/src/gustav_agent_broker_client/stream.py` | 98 % |
| `components/client/src/gustav_agent_broker_client/testing/__init__.py` | 100 % |
| `components/client/src/gustav_agent_broker_client/testing/contract.py` | 97 % |
| `components/client/src/gustav_agent_broker_client/testing/fake.py` | 97 % |
