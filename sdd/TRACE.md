# Requirement Trace (TRACE) — Agent Broker

**SDD template version:** 2/Service

## Terms

None.

## 1. Requirements

| DESIGN item | Container | Component | Module |
| --- | --- | --- | --- |
| DESIGN 6.1.1 | Broker service | api | `components/broker_service/src/gustav_agent_broker_service/api.py` |
| DESIGN 6.1.1: Streams | Broker service | event proxy | `components/broker_service/src/gustav_agent_broker_service/proxy.py` |
| DESIGN 6.1.1: Streams | Broker service | event proxy | `components/broker_service/src/gustav_agent_broker_service/streams.py` |
| DESIGN 6.1.1: Deletions | Broker service | deletions | `components/broker_service/src/gustav_agent_broker_service/deletions.py` |
| DESIGN 6.1.1: Text language | Broker service | language | `components/broker_service/src/gustav_agent_broker_service/language.py` |
| DESIGN 6.1.1: Heartbeat | Broker service | event proxy | `components/broker_service/src/gustav_agent_broker_service/streams.py` |
| DESIGN 6.1.1: Test doubles | Client library | — | `components/client/src/gustav_agent_broker_client/testing` |
| DESIGN 6.1.2 | Agent API contract | — | `components/client/src/gustav_agent_broker_client/messages.schema.json` |
| DESIGN 6.1.2 | Client library | — | `components/client/src/gustav_agent_broker_client/contract.py` |
| DESIGN 6.1.2 | Broker service | provider | `components/broker_service/src/gustav_agent_broker_service/agent_api.py` |
| DESIGN 6.1.3 | Client library | — | — |
| DESIGN 6.1.3: Broker client | Client library | Broker client | `components/client/src/gustav_agent_broker_client/client.py` |
| DESIGN 6.1.3: Broker client | Client library | Broker client | `components/client/src/gustav_agent_broker_client/stream.py` |
| DESIGN 6.1.3: Session client | Client library | Session client | `components/client/src/gustav_agent_broker_client/client.py` |
| DESIGN 6.1.3: Session client | Client library | Session client | `components/client/src/gustav_agent_broker_client/stream.py` |
| DESIGN 6.1.4 | host | — | `components/broker_service/run.sh` |
| DESIGN 6.1.4 | host | — | `components/client/run.sh` |
| DESIGN 6.1.4 | host | — | `run.sh` |
| DESIGN 6.1.4 | host | — | `prepare.sh` |
| DESIGN 6.2: api | Broker service | api | `components/broker_service/src/gustav_agent_broker_service/api.py` |
| DESIGN 6.2: router | Broker service | router | `components/broker_service/src/gustav_agent_broker_service/router.py` |
| DESIGN 6.2: provider | Broker service | provider | `components/broker_service/src/gustav_agent_broker_service/provider.py` |
| DESIGN 6.2: provider | Broker service | provider | `components/broker_service/src/gustav_agent_broker_service/agent_api.py` |
| DESIGN 6.2: provider | Broker service | provider | `components/broker_service/src/gustav_agent_broker_service/opencode.py` |
| DESIGN 6.2: container control | Broker service | container control | `components/broker_service/src/gustav_agent_broker_service/hostops.py` |
| DESIGN 6.2: container control | Broker service | container control | `components/broker_service/src/gustav_agent_broker_service/docker.py` |
| DESIGN 6.2: deletions | Broker service | deletions | `components/broker_service/src/gustav_agent_broker_service/deletions.py` |
| DESIGN 6.2: deletions | Broker service | deletions | `components/broker_service/src/gustav_agent_broker_service/database.py` |
| DESIGN 6.2: event proxy | Broker service | event proxy | `components/broker_service/src/gustav_agent_broker_service/proxy.py` |
| DESIGN 6.2: event proxy | Broker service | event proxy | `components/broker_service/src/gustav_agent_broker_service/streams.py` |
| DESIGN 6.2: language | Broker service | language | `components/broker_service/src/gustav_agent_broker_service/language.py` |
| DESIGN 6.2.1 | Broker service | provider | `components/broker_service/src/gustav_agent_broker_service/opencode.py` |
| DESIGN 6.2.2 | Broker service | container control | `components/broker_service/src/gustav_agent_broker_service/hostops.py` |
| DESIGN 6.2.2 | Broker service | container control | `components/broker_service/src/gustav_agent_broker_service/docker.py` |
| DESIGN 8.1 | Broker service | deletions | `components/broker_service/src/gustav_agent_broker_service/database.py` |
| DESIGN 8.1 | Broker service | deletions | `components/broker_service/src/gustav_agent_broker_service/deletions.py` |
| DESIGN 8.2 | Agent API contract | — | `components/client/src/gustav_agent_broker_client/messages.schema.json` |
| DESIGN 8.2 | Client library | — | `components/client/src/gustav_agent_broker_client/messages.py` |
| DESIGN 8.3 | Broker service | — | `components/broker_service/config/config.yaml` |
| DESIGN 8.3 | Broker service | — | `components/broker_service/src/gustav_agent_broker_service/settings.py` |
| DESIGN 8.3 | Broker service | — | `components/broker_service/src/gustav_agent_broker_service/config.py` |
| DESIGN 8.4 | Broker service | — | `components/broker_service/src/gustav_agent_broker_service/app.py` |
| DESIGN 8.4 | Broker service | — | `components/broker_service/src/gustav_agent_broker_service/settings.py` |

## 2. Open issues

None.
