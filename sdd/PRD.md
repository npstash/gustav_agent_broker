# Product Requirements Document (PRD) — Agent Broker

**SDD template version:** 2/Service

## Terms

- **Agent:** a coding agent that the broker serves, e.g. the Claude server or OpenCode.
- **Agent API:** the API that an agent implements to work with the broker with no adapter.
- **Agent API contract:** the message schema and the operations of the agent API.
- **Broker:** the broker service. It passes each call of a client to the agent, passes the events back, and controls the container of each agent.
- **Chat:** a stored chat of one user in one workspace.
- **Current chat:** the chat in which the next command of a session runs. A session has exactly one current chat.
- **Session:** the work of one client and one user with one agent. A session has one current chat. The client can change the current chat of a session.
- **User:** a person that a client works for. The client names the user with a user ID.
- **Workspace:** a folder of one user at an agent. Each chat belongs to one workspace.

## 1. Goal and context

- **Vision:** The Agent Broker gives one API for several coding agents.

## 4. Scope

### In scope

- The broker service. A client selects an agent and a session in each call. The broker passes the call to the agent, passes the events back, and controls the container of each agent.
- The client library for the client programs.
- The agent API contract. An agent that implements it needs no adapter.
- The support of two agents: Claude server and OpenCode.

### Out of scope (non-goals)

- RAG.
- The model providers of OpenCode.
- The inside of each agent.

## 6. Drivers

- **D-01** — Clients use several coding agents through one API.
- **D-02** — Several clients work in parallel. Several users share one agent.
- **D-03** — The service holds secrets of other systems. No image, repository file, log or client gets them.
- **D-04** — A fault in the service container must not give access to the host.

## 7. Constraints

- **C-01** — OpenCode is not changed. The broker adapts to its API (version 2.4.2).
- **C-02** — The service does not check the user that a caller names. The client proves the user.
- **C-03** — Each client uses one agent and one session at a time.
- **C-04** — The service publishes no port. Only the containers of its Docker networks reach it. These containers are trusted: the service has no TLS and one login that all clients share.

## 8. Open issues

None.
