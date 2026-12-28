# Design — Agent Broker

**SDD template version:** 2

## Terms

- **Client ID:** the ID that a client gives when it creates a session. The session keeps it.
- **Client stream:** a stream that a client reads from the broker.
- **Turn:** the work of an agent on one command, or on a task that the agent starts itself, until its result.
- **Upstream stream:** a stream that the broker reads from an agent: one session stream for each client session stream, and one agent stream for each agent.

## 1. Constraints

### 1.1 Design constraints

- **DC-01** — The broker keeps no state on disk, and in its database only the deletions that an agent did not confirm yet. A restart of the broker loses no data and no accepted deletion.
- **DC-02** — The container of the broker is in the Docker networks `gustav` and `agents`. The agents are containers in `agents`. The broker, its clients and the agents reach each other by container name. The broker calls each agent with HTTP.
- **DC-03** — The broker controls the agent containers only through the host operation service hostops. The container of the broker has no Docker socket.
- **DC-04** — The broker publishes no port. Only the containers of its Docker networks reach it. These containers are trusted: the broker has no TLS and one login that all clients share.

### 1.2 PRD map

| Entry | DESIGN items |
| --- | --- |
| D-01 | 5.1, 6.1.1, 6.1.2, 6.2.1 |
| D-02 | 6.1.1 |
| D-03 | 3, 8.3, 8.4, 9, DESIGN-OI-11 |
| D-04 | 6.2.2, 9 |
| C-01 | 6.2.1 |
| C-02 | 6.1.1, DESIGN-OI-08 |
| C-03 | 6.1.3 |
| DC-01 | 6.1.1, 6.2.1, 8.1, KF-07 |
| DC-02 | 3, 4, 6.1.2, 8.3, 9 |
| DC-03 | 6.2.2, 9, KF-02 |
| DC-04 | 6.1.1, 8.4, 9 |

## 2. Architecture choices

None.

## 3. System context (C4 level 1)

System boundary: the broker service, its client library and the agent API contract. The agents, the database server, hostops, the credential daemon, Docker and the vault are outside.

```mermaid
flowchart TD
    C[Client program<br/><i>voice client, future RAG client</i>] -->|commands, events, HTTP| B[Agent Broker<br/><i>this system</i>]
    B -->|agent API, HTTP, basic authentication| A1[Claude server<br/><i>agent</i>]
    B -->|OpenCode API, HTTP, basic authentication| A2[OpenCode<br/><i>agent</i>]
    B -->|open deletions, PostgreSQL protocol| DB[(PostgreSQL<br/><i>external system</i>)]:::external
    B -->|start, stop, restart, inspect, events; Unix socket| H[hostops<br/><i>external system, project maya_hostops</i>]:::external
    H -->|controls the containers| D[Docker engine<br/><i>external system</i>]:::external
    B -->|gets secrets with maya-creds, Unix socket| K[Credential daemon<br/><i>external system, maya-creds-vaultkeeper-daemon</i>]:::external
    K -->|reads secrets| V[(Vault of the broker<br/><i>vault</i>)]:::external
```

- **Client program:** a program that sends commands to an agent and reads the events, e.g. the voice client. A RAG client is a future client. It uses the client library.
- **Claude server:** the agent for Claude Code. It implements the agent API of this project.
- **OpenCode:** an agent with its own API. The broker has an adapter for it.
- **PostgreSQL:** the database server of the target environment. The broker has its own database and its own role there (section 8.1).
- **hostops:** the host operation service of the host. It inspects, starts, stops and restarts the granted containers and sends their events (HOSTOPS_SOCKET, section 6.2.2).
- **Credential daemon:** the credential daemon of maya-creds on the host. It gives the secrets of the granted vault through the socket CREDENTIAL_SOCKET (section 8.4).
- **Docker engine:** runs the agent containers.
- **Vault of the broker:** holds the secrets of the broker (section 8.4). The container never mounts it.

## 4. Containers (C4 level 2)

```mermaid
flowchart TD
    C[Client program] --> L
    subgraph S[Agent Broker]
        L[Client library<br/><i>Python wheel</i>] -->|JSON and SSE, HTTP| B[Broker service<br/><i>Python, aiohttp, Docker container</i>]
        SC[Agent API contract<br/><i>JSON Schema file</i>]
    end
    B -->|agent API| A1[Claude server]
    B -->|OpenCode API| A2[OpenCode]
    B -->|open deletions| DB[(PostgreSQL)]
    B -->|hostops socket| H[hostops]
    B -->|secrets, Unix socket| K[Credential daemon]
    A1 -.->|implements| SC
    L -.->|uses| SC
```

- **Broker service:** the HTTP API, the routing to the agents, the event streams and the container control. Its code is Python in the folder `components/broker_service`: the package `gustav_agent_broker_service` in `src/`, the tests in `tests/`.
- **Client library:** the broker client, the session client, the message schema, the contract suites and the verified fake of the broker API. Its code is Python in the folder `components/client`: the package `gustav_agent_broker_client` in `src/`, the tests in `tests/`. The wheel is `gustav-agent-broker-client`. Its only dependencies are aiohttp and jsonschema. Each client project installs the wheel of a release (section 9).
- **Agent API contract:** `messages.schema.json` (section 8.2) and the operations of section 6.1.2. An agent that implements it needs no adapter.

## 5. Components (C4 level 3)

### 5.1 Broker service

```mermaid
flowchart TD
    subgraph B[Broker service]
        API[api] --> R[router]
        API --> E[event proxy]
        R --> P1[provider: agent_api]
        R --> P2[provider: opencode]
        API --> CC[container control]
        API --> DL[deletions]
        DL --> R
        E --> P1
        E --> P2
        E --> CC
        E --> LG[language]
    end
    P1 -->|HTTP, SSE| A1[Claude server]
    P2 -->|HTTP, SSE| A2[OpenCode]
    CC -->|hostops socket| H[hostops]
    DL -->|PostgreSQL protocol| DB[(PostgreSQL)]
```

- **api:** HTTP basic authentication, validation of each message against the schema, error answers.
- **router:** finds the provider of the agent that the URL names.
- **provider:** the interface to one kind of agent. The configuration gives the provider of each agent.
  - **agent_api:** passes each call to an agent that implements the agent API.
  - **opencode:** translates each call and each event to and from the OpenCode API (section 6.2.1). A chat is a session of OpenCode. The data of a broker session is in the metadata of its current chat.
- **container control:** starts, stops, restarts and inspects the container of an agent, and gives its lifecycle events. It uses hostops (section 6.2.2).
- **deletions:** stores each deletion of a user, a chat or a session, and repeats it until the agent confirms it (section 6.1.1, "Deletions").
- **event proxy:** opens one upstream stream for each client session stream. It keeps one upstream agent stream for each agent and merges them into the broker stream. It sends the heartbeat.
- **language:** gives the language of each free text of each agent (section 6.1.1, "Text language"). The event proxy uses it. An agent can give the language of a `status` or a `notice`.

### 5.2 Client library

```mermaid
flowchart TD
    subgraph L[Client library]
        BC[Broker client] -->|makes| SC[Session client]
    end
    BC -->|JSON and SSE, HTTP| B[Broker service]
    SC -->|JSON and SSE, HTTP| B
```

- **Broker client:** one connection to one broker with one client ID. It lists and controls the agents, reads the broker stream, and makes session clients. One process can hold several broker clients.
- **Session client:** one session of one agent. It sends the commands and the interrupt, changes the current chat and the settings, and reads the session stream.

## 6. Interfaces

### 6.1 Container interfaces

#### 6.1.1 Broker API

HTTP on each address of BROKER_HOST (`0.0.0.0`), port BROKER_PORT (38443). Each request needs HTTP basic authentication with the API login (section 8.4). All clients use the same login. Section 8.2 gives the schema of each message.

`{agent}` is the name of an agent from the configuration. `{id}` is a session ID that the agent or its provider made. `{chat}` is a chat ID that the agent made.

| Operation | Description |
| --- | --- |
| `GET /agents` | `AgentList`. For each agent: name, provider, container state, agent state, version. The broker asks hostops and the agent at each call. It does not answer from a cache. A disabled agent is not in the list, and each call for it gives `404`; the broker does not touch its container. An agent that the broker cannot reach has the version `""`. |
| `POST /agents/{agent}/start` | Starts the container of the agent. The broker closes each session stream of the agent. `AgentResult`. |
| `POST /agents/{agent}/stop` | Stops the container. The broker closes each session stream of the agent. `AgentResult`. |
| `POST /agents/{agent}/restart` | Restarts the container. The broker closes each session stream of the agent. `AgentResult`. |
| `GET /agents/{agent}/config` | `ConfigValues`: all configuration values of the agent. Each agent has the keys `logging.levels.<component>` with the values `ERROR`, `WARNING`, `INFO` or `DEBUG`. The level of a component selects its `log` events on the broker stream. The other keys belong to the agent. |
| `GET /agents/{agent}/config/{key}` | `ConfigValue`: one value. Dotted key. |
| `PUT /agents/{agent}/config/{key}` | Body `ConfigSetRequest`. `ConfigSetResult` with `applied`: `now` or `at_restart`. |
| `GET /events` | Broker stream (SSE) for all agents. See "Streams". |
| `GET /agents/{agent}/models` | `ModelList`: the models of the agent and its DEFAULT_MODEL. A client uses DEFAULT_MODEL as its starting value. See "Session settings". |
| `GET /agents/{agent}/efforts` | `EffortList`: the efforts of the agent and its DEFAULT_EFFORT. See "Session settings". |
| `POST /agents/{agent}/sessions` | Body `SessionCreateRequest`: `client` (required), `user_id` (required), `tools` (optional), `instructions` (optional), and the first chat. The first chat is `chat`, the ID of an existing chat of the user, or a new chat: `workspace` (required), `model` (required), `effort` (optional), `force` (optional, default `false`). A request with both gives `400` `bad_request`. Creates a session. Answer `201` `Session`. A new chat: `404` `workspace_not_found` if the folder does not exist and `force` is `false`; `400` `invalid_setting` for a model or an effort that the agent does not have. An existing chat: `404` `not_found` if it does not exist or belongs to another user; `409` `chat_in_use` if another session has it as current chat or holds it ("Sessions and chats"). `400` `unsupported_tools` for a tool policy that the agent cannot apply, also to an existing chat. `400` `bad_request` for a user ID or a workspace that is not valid. An agent can lose a session that has no command yet when the agent restarts. Its ID then gives `404`. |
| `POST /agents/{agent}/sessions/{id}/chat` | Body `ChatSelectRequest`: `chat`, an existing chat of the user of the session, or a new chat with `workspace`, `model`, `effort` and `force` as for a new session. The chat becomes the current chat of the session (KF-04). Answer `Session`. The session stream gets the event `chat`. The current chat again: no change and no event. `409` `busy` in the state `working`. `409` `chat_in_use` if another session has the chat as current chat or holds it ("Sessions and chats"). `404` `not_found` for a chat that does not exist and for a chat of another user: one answer for both. The other errors as for a new session. |
| `PUT /agents/{agent}/sessions/{id}/settings` | Body `SessionSettingsRequest`: `model`, `effort`, `instructions`, or more than one of them. `model` and `effort` change the current chat. `instructions` change the session. Answer `Session`. `409` `busy` in the state `working`. `400` `invalid_setting` as for a new chat. |
| `GET /agents/{agent}/sessions?client={client}&user_id={user_id}` | `SessionList`: the sessions of the agent that have this client ID. With `user_id`: only the sessions of this user. `client` is required, `user_id` is optional. A `user_id` that is not a user ID gives `400` `bad_request`. The broker reads all sessions from the agent and filters them. |
| `GET /agents/{agent}/sessions/{id}` | `Session` with its current `state` and its current chat. The broker reads it from the agent at each call. |
| `DELETE /agents/{agent}/sessions/{id}` | Deletes the session at the agent. The agent closes the session stream. The current chat stays, with `session` `null`: a client can select it later, or delete it. Answer `204` with no body. In the state `working`, the agent first stops the command as an interrupt does ("Failures"). Then it removes the session. The chat holds no running command. If the command does not stop, the session stays and the deletion stays open ("Deletions"). |
| `GET /agents/{agent}/chats?user_id={user_id}` | `ChatList`: the chats of one user. `user_id` is required. No `user_id`, or a `user_id` that is not a user ID, gives `400` `bad_request`. |
| `DELETE /agents/{agent}/chats/{chat}` | Deletes the chat at the agent. Answer `204` with no body. `409` `chat_in_use` if a session has it as current chat or holds it ("Sessions and chats"). `404` `not_found` for a chat that does not exist. See "Deletions". |
| `GET /agents/{agent}/workspaces?user_id={user_id}` | `WorkspaceList`: the names of the workspaces of one user, sorted, also a workspace with no chat. A user with no data gives an empty list. `user_id` is required, as for the list of the chats. |
| `DELETE /agents/{agent}/users/{user_id}` | Deletes the sessions, the chats and the workspace folders of the user at the agent. A command that runs stops first. Answer `204` with no body, or `202` `Deletion`. A user with no data is no error. A `user_id` that is not a user ID gives `400` `bad_request`. See "Deletions". |
| `GET /deletions` | `DeletionList`: the open deletions of all agents, the oldest first. |
| `DELETE /deletions/{deletion}` | Drops an open deletion: the broker does not repeat it. The data stays at the agent. Answer `204` with no body. `404` `not_found` for a deletion that is not open. |
| `GET /agents/{agent}/sessions/{id}/events` | Session stream (SSE). See "Streams". |
| `POST /agents/{agent}/sessions/{id}/commands` | Body `CommandRequest`. Starts a command. A text that starts with `/` is a slash command of the agent. The agent replies to a slash command that it does not know with a text that says so. Answer `202` `CommandAccepted`: `accepted`, or `duplicate` for the ID of the last command of the session (runs nothing). `409` `busy` in the state `working`. In the state `stopped`, the agent tries the session again before it runs the command ("Failures"). |
| `POST /agents/{agent}/sessions/{id}/interrupt` | Stops the command that runs. The session stream gets `notice` `command_dropped` for it, then `state` `idle`. With no command that runs: no action and no start of resources. Answer `SessionResult` with the current state. |
| Errors | `ErrorResponse` with `400`, `401`, `404`, `409` (`busy` or `chat_in_use`), `503` `agent_unavailable`, or `503` `database_unavailable`. `503` `database_unavailable` comes when the broker cannot reach its database: only for a deletion and for the calls of `/deletions`. `503` `agent_unavailable` comes when the broker cannot reach the agent or hostops, when the agent refuses the login of the broker (`401`), when hostops gives an error, and when the broker stops. `404` also comes when the container of an agent does not exist. An error answer of an agent that is not an `ErrorResponse` gets the error value of its status. The broker waits AGENT_REQUEST_TIMEOUT (10 s) for an agent and DOCKER_CONTROL_TIMEOUT (55 s) for start, stop and restart; then `503`. |

**Sessions and chats.** A session is the work of one client and one user with one agent. A chat is a stored chat of one user in one workspace.

- A session has a client ID, a user, a tool policy, instructions and a state. It has exactly one current chat. The session ID never changes, also when the current chat changes.
- A chat has a user, a workspace, a model, an effort and a title. It keeps its workspace for its whole life. A chat is the current chat of at most one session.
- `Session` gives its current chat as a full `Chat`. `Chat` gives `session`: the ID of the session that has it as current chat, or `null`.
- The current chat changes in three cases. A client selects a chat (`POST .../chat`). The agent starts a new chat for its slash command `/clear`. The agent starts a new chat after a failed resume ("Failures").
- Each time, the session stream gets the event `chat` with the new current chat. If the new chat has another state than the last state of the stream, the event `state` follows. The next command runs in the new current chat. A new stream does not get `chat` at its start: a client reads the session for its current chat.
- After a change, the chat before stays, with `session` `null`. The deletion of a session keeps its chat too.
- After a change, an agent can let the session hold its chat before, e.g. until it stores the new current chat. A chat that a session holds is not a current chat: each list gives it with `session` `null`. A client cannot see the hold in a list.
- An agent can refuse a chat that another session holds with `409` `chat_in_use`. This applies to a select, a new session with the chat and `DELETE` of the chat. The session that holds the chat can select it. The hold ends when the agent stores the new current chat, or when the session is deleted. The design of each agent tells if it holds a chat, and when it stores the new current chat.
- The session stream, the replay of the last reply, the duplicate check of the command ID and the current language ("Text language") belong to the session. A change of the chat does not change them. The replay gives only a reply of the session.
- The agent stores the sessions and the chats. The broker stores only the open deletions ("Deletions").
- The field `agent` of a session and of a chat is the name of the agent in the configuration of the broker. The broker writes it.
- Any client can use any session ID and any chat ID. The client ID is not a security measure.
- A client stores the ID of each session that it uses.

**Users and workspaces.** A user ID (`UserId`) is 1 to USER_ID_MAX (32) characters of `a-z`, `0-9`, `_` and `-`.

- The client names the user in each call that needs one: a new session, the chat list and the user filter of the session list. A user ID that is not valid gives `400` `bad_request`.
- The broker and the agents do not check who the client is and do not check the user. Nothing separates the users on the agent side (DESIGN-OI-08).
- The user root is `<workspace root of the agent>/<user ID>`. A workspace is one folder directly below the user root. The folder of a chat is `<workspace root of the agent>/<user ID>/<workspace>`.
- `workspace` is a path relative to the user root. `/x`, `./x` and `x` mean the folder `x` below the user root. The user root is not a workspace: `/`, `.` and an empty path give `400` `bad_request`.
- The agent rejects a nested path, a path with `..`, and a name with a first `.` or a control character (`400` `bad_request`). The agent does not remove or trim a character of a name: e.g. `x/` gives `400`.
- The design of each agent tells if it detects a symbolic link. The provider `opencode` does not detect one (section 6.2.1).
- With `force`, the agent creates the user root and the workspace folder if they do not exist.
- The chats of a user are the chats in the workspaces below the user root. A chat in another folder is no chat of a user. No list gives it.
- `Chat` gives `workspace` (the relative form, e.g. `x`) and `workspace_path` (the path that the agent uses).
- No part translates paths in a chat. The chat uses the paths of the agent.

**Deletions.** The deletion of a user, a chat or a session is complete only when the agent confirms it.

- The broker stores the deletion before it calls the agent. It removes the entry when the agent confirms the deletion. An entry that exists is an open deletion.
- The answer is `204` if the agent confirms the deletion in DELETION_ANSWER_WAIT (10 s). Else it is `202` with the open `Deletion`: the broker accepted the deletion and repeats it.
- The broker also accepts a deletion for an agent that it cannot reach. If it cannot store the deletion, it answers `503` `database_unavailable` and does not call the agent.
- An agent can refuse the first try of the deletion of a chat or a session, e.g. with `409` `chat_in_use` or `404` `not_found`. Then the client gets this answer, and no entry stays.
- In a repeat, `404` for a chat or a session confirms the deletion: the try before can be done without its answer. Each other error answer keeps the deletion open.
- An error answer to the deletion of a user never confirms it: an agent answers `204` for a user with no data.
- The wait between two tries starts with DELETION_RETRY_MIN (60 s) and doubles up to DELETION_RETRY_MAX (3600 s). There is no last try.
- After a restart, the broker tries each open deletion at once.
- The same deletion again gives the open deletion and starts the next try at once.
- An open deletion of an agent that the broker does not serve stays open until the broker serves the agent, or a client drops it.

**Session settings.** Each session has a tool policy and instructions. Each chat has a model and an effort. The broker keeps none of them: the agent stores them with the session and with the chat.

- `model` is an ID from `GET /models` of the agent. It is required for a new chat. No setting of an agent or of the broker gives a model to a chat.
- `effort` is a value from `GET /efforts`. A new chat without it gets DEFAULT_EFFORT of the agent. An agent with no efforts gives the list `["auto"]`.
- DEFAULT_MODEL and DEFAULT_EFFORT are values of each agent. A client uses them as its starting values. The client keeps its own choice. The agent design defines the values.
- `PUT .../settings` changes the model or the effort of the current chat, or the instructions of the session. The next command uses the new values. No other session and no other chat changes.
- `instructions` is a text of the client for the agent in one session, e.g. how to answer a spoken command. The agent keeps it with the session and gives it to its model, also in a new current chat: as a part of the system prompt, or in another way if the agent has no system prompt for one session. The broker does not read the text. A client can send the same instructions again: the agent applies them only when they differ from the instructions of the session. An empty text removes them.
- `tools` is a `ToolPolicy`: `allow` (a list of tool names, or `null` for each tool of the agent) and `deny` (a list of tool names). A tool in `deny` is never available. Without `tools`: `allow` `null`, `deny` empty, which is each tool of the agent.
- The tool policy is fixed for the life of the session. It cannot change. It applies to each chat that becomes the current chat of the session.
- Tool names and model IDs are the names of the agent. The broker does not translate them.
- An agent that cannot apply a policy refuses it with `400` `unsupported_tools`, also for an existing chat that a session selects. It never runs a session with more tools than the policy allows.
- `Session` gives `tools`. `Chat` gives `model` and `effort`.

**Session state.** The field `state` of a session:

| State | Meaning | A new command |
| --- | --- | --- |
| `idle` | No command runs. | Runs. |
| `working` | A command runs. | `409` `busy`. |
| `stopped` | The agent cannot continue the session after a failure. | The agent tries the session again, then runs the command. |

A stream of a `stopped` session gets `state` `stopped` and starts nothing.

**Failures.** Each agent shows a failure to the clients in the same way:

- A command that ends with an error gives `notice` `command_failed` with its `command_id` and the error text. Then `state` `idle`.
- A failure of the agent while a command runs gives `notice` `command_failed` for that command. Then the agent tries to continue the session: `state` `idle` if it can, `stopped` if it cannot.
- A command that ends with no result gives `notice` `command_dropped`: an interrupt, or a command that the agent drops.
- The deletion of a session in the state `working` gives `notice` `command_dropped` for the command and `state` `idle`. Then the session stream closes.
- `notice` `lifecycle` on a session stream tells only about the session: it started, was resumed, has a new chat, crashed, or stopped.
- When the agent cannot resume the current chat and starts a new chat in the same workspace, the new chat becomes the current chat of the session. The session stream gets the event `chat`. The chat before stays.
- When the upstream session stream ends in the state `working`, e.g. the container of the agent ends, the broker sends `notice` `command_failed` for the open command. Then it closes the client stream. The client connects again.
- The broker stream gives the end of a container (`notice` `lifecycle`). While the agent is not reachable, each call for it gives `503` `agent_unavailable`.

**Background results.** An agent can start a turn itself, e.g. when a background task of an earlier command ends. A turn that ends while no command is open gives `notice` `background_result` with the result text. It has no `command_id`. A turn without text gives no notice. If a command is open, the agent puts the result into the turn of the command: it comes with the reply.

**Events.**

| Event | Meaning |
| --- | --- |
| `state` | The state of the session ("Session state"). |
| `status` | A short text for a person about the current activity of the agent, e.g. the tool that it uses. A client can speak it. Kind `activity`: what the agent does now. Kind `retry`: a request of the agent to its model failed, and the agent tries again; `attempt` is the number of the next try (the first try is 1), `retry_at` its time in UTC, `text` the error. `language` is the language of the text ("Text language"). Each agent sends `retry` for its own retries. |
| `reply` | The answer to a command, with its `command_id` and its `language`. The broker gives the language ("Text language"). |
| `notice` | A failure or a change of the session ("Failures"), or a background result ("Background results"), with its `language`. The broker gives the language ("Text language"). |
| `log` | A log line of the agent, with its component and level. |
| `chat` | The new current chat of the session, as a `Chat` in the field `chat` ("Sessions and chats"). It has no free text and no language. |

**Streams.** Both streams are SSE. The field `event` holds the type. The field `data` holds the JSON body. Events have no `id`.

| Stream | Events | Fields in each event |
| --- | --- | --- |
| Session stream | `state`, `status`, `reply`, `notice` with the kinds `command_failed`, `command_dropped`, `background_result` and `lifecycle` (of the session), `chat` | `agent`, `session` |
| Broker stream | `notice` with the kind `lifecycle` (container started, restarted, ended; agent reachable, not reachable), `log` (log lines of an agent) | `agent` |

- A container gives one lifecycle event for each end, with the exit code in the text. Docker sends the same event for a stop and for a crash. The broker does not remember which stops it started itself, so it does not tell the two apart.
- The first event of a session stream is the current `state` of the session.
- Then the agent sends the last reply or background result again, if it is not older than REPLY_REPLAY (600 s) and no stream got it.
- After that, a stream carries only live events.
- Several streams can read one session. Each one gets each event.
- When the broker loses the upstream stream of a session, it closes the client stream. The client connects again.
- When a client closes its stream, the broker closes the upstream stream.
- Each client stream has a send queue of STREAM_QUEUE_LIMIT (100) events. When an event comes and the queue is full, the broker treats the link as broken. It closes the client stream and its upstream stream.
- The broker does not pass an event of an agent that does not agree with the schema.
- The broker drops no other event of a client stream that stays open: the stream gets each event in order.

**Text language.** The broker gives the language of each free text of an agent, for each agent. One mechanism applies to all agents. The free texts are the `message` of a `reply`, the `text` of a `notice` of each kind, and the `text` of a `status` of each kind. An `activity` text can hold words of the agent. A `log` has no language.

- An agent can give the `language` of a `status` or a `notice`. It gives it only for a text that its own code writes, e.g. the fixed text of a tool action. The broker keeps this language and does not detect. The rules below apply to a text with no language from the agent.
- A text that the broker writes itself into a session stream, e.g. the notice for the end of the upstream stream, has the language `en`. The provider opencode gives `en` for its own status texts.
- Each session has a current language. At first it is the first language of LANGUAGES (`en`).
- The broker detects the language of a text with LANGUAGES and LANGUAGE_THRESHOLD (0.70). A text of fewer than LANGUAGE_MIN_WORDS (4) words, or a text below the threshold, gets the current language. Else it gets the detected language.
- The language of a reply and of a background result becomes the current language. The language of the other texts does not change it.
- A notice of the broker stream has no session. It uses the first language of LANGUAGES as the current language.
- The reply to a slash command has the language `en` and does not change the current language.
- A reply that comes again, e.g. the replay at the start of a stream, has the same language as the first time.
- The current language stays in memory. A restart of the broker or the deletion of the session resets it.

**Heartbeat.** The broker writes an SSE comment line on each stream after HEARTBEAT_INTERVAL (15 s) with no data. A client that gets no data for HEARTBEAT_TIMEOUT (45 s) closes the connection and connects again. If a heartbeat write fails, the broker closes the upstream stream of that client.

**Test doubles.** The package `gustav_agent_broker_client.testing` of the wheel has the verified fake of this API (`FakeBroker`) and its contract suite (`run_broker_contract`).

- The fake runs on 127.0.0.1 with HTTP.
- A client uses the fake in its tests. A test sets the state of the fake (e.g. `add_session`, `add_chat`, `models`, `unsupported_tools`), sends events on its streams and reads the requests that it got. `on_command` gets each accepted command, e.g. to play the events of an agent. A change of the chat sends the event `chat`, as the broker does. `change_chat` plays a change of the agent, e.g. `/clear`. The fake gives `duplicate` for the last command ID of a session, and makes a new chat for `/clear`.
- `run_broker_contract` has the parameter `skip`: the names of cases that do not apply to an agent, e.g. `clear_gives_a_new_chat` for the provider `opencode`.
- The tests of the client library run the contract suite against the fake. The tests of the broker service run it against the broker.

##### Known limits

- The chats of earlier versions directly below the workspace root are not chats of a user. No list gives them.

#### 6.1.2 Agent API

An agent implements this API to work with the provider `agent_api`. HTTP (DC-02). The broker sends its login at the agent with HTTP basic authentication in each request, also for each stream (section 8.4). The messages are the same as in section 6.1.1.

| Operation | Description |
| --- | --- |
| `GET /status` | `AgentStatus`: uptime, version, number of open sessions. |
| `GET /config`, `GET /config/{key}`, `PUT /config/{key}` | As in section 6.1.1. |
| `GET /events` | Agent stream (SSE): `notice` with the kind `lifecycle`, and `log`. |
| `GET /models`, `GET /efforts` | As `GET /agents/{agent}/models` and `GET /agents/{agent}/efforts`. |
| `POST /sessions` | As `POST /agents/{agent}/sessions`. |
| `POST /sessions/{id}/chat` | As `POST /agents/{agent}/sessions/{id}/chat`. |
| `PUT /sessions/{id}/settings` | As `PUT /agents/{agent}/sessions/{id}/settings`. |
| `GET /sessions` | `SessionList` with all sessions of the agent. No filter. |
| `GET /chats?user_id={user_id}` | As `GET /agents/{agent}/chats`. `user_id` is required. |
| `DELETE /chats/{chat}` | As `DELETE /agents/{agent}/chats/{chat}`, without `202`. |
| `GET /workspaces?user_id={user_id}` | As `GET /agents/{agent}/workspaces`. |
| `DELETE /users/{user_id}` | Deletes the sessions, the chats and the workspace folders of the user. Answer `204` with no body after the end of the deletion, also for a user with no data. |
| `GET /sessions/{id}`, `DELETE /sessions/{id}` | As in section 6.1.1. |
| `GET /sessions/{id}/events` | Session stream, as in section 6.1.1. |
| `POST /sessions/{id}/commands`, `POST /sessions/{id}/interrupt` | As in section 6.1.1. |

Rules for an agent:

- The agent follows the session states and the failures of section 6.1.1.
- The client library has the contract suite of this API (`gustav_agent_broker_client.contract`, `run_contract`). An agent runs it against its own code. The tests of the broker run it against their fake agent. The suite makes sessions and chats of the users `contract` and `contract-other`, and of users with a random ID, in the workspaces `contract` and `contract-second`, with `force`. A case waits CONTRACT_EVENT_WAIT (10 s) for an event, and for the state `idle` after an interrupt.
- The agent stores the client ID, the user, the tool policy and the instructions with the session. It stores the user, the workspace, the model and the effort with the chat.
- The session ID does not change during the life of a session, also when its current chat changes.
- `DELETE /sessions/{id}` removes only the session. `DELETE /chats/{chat}` removes the stored chat.
- An agent can let a session hold its chat before after a change of the chat (section 6.1.1, "Sessions and chats"). Then the agent gives that chat with `session` `null`, and it can refuse it for another session with `409` `chat_in_use`. The contract suite passes with a hold and without one: it uses a chat before of a session only from that session.
- `DELETE /sessions/{id}` of a working session stops the command first, as an interrupt does. The agent writes no data of the deleted session after its deletion, also not at the end of the stopped command.
- `DELETE /users/{user_id}` stops each command of the user first. A repeat after a partial deletion completes it. The agent continues the deletion if the broker goes away. The broker waits USER_DELETE_TIMEOUT (300 s) for the answer.
- `/clear` gives the session a new current chat in the workspace of the chat before, and the event `chat`. The contract suite checks it.
- In a `Session` and in a `Chat`, the agent writes its own name into `agent`. The broker replaces it with the name in its configuration, also in the chat of a `chat` event.
- A `reply` event of the agent API has no field `language` (section 8.2). The broker gives it (section 6.1.1). In a `status` and a `notice`, the field `language` is optional for the agent (section 6.1.1, "Text language").
- The agent sends no heartbeat. The connection to the broker is local.
- The agent does not send the field `agent` in an event. The broker writes the name of the agent into each event that it passes to a client. In the agent API, the field is optional (section 8.2).
- The agent has no operation that restarts it. The broker restarts its container.
- An open session stream tells the agent that a client uses the session. The agent decides when it opens and closes its resources for the session.

#### 6.1.3 Client library

| Part | Interface |
| --- | --- |
| Broker client | Made with the broker URL, the login and a client ID. Lists the agents. Starts, stops and restarts an agent. Reads and sets the configuration of an agent. Gives the events of the broker stream. Lists the models and the efforts of an agent. Lists the sessions of its client ID, optionally of one user. Lists the chats and the workspaces of a user. Creates a session (user ID, first chat, optional tool policy, optional instructions) and returns a session client. Reads a session. Changes the settings of a session. Changes the current chat of a session. Returns a session client for a known session ID. Deletes a session, a chat or a user. Lists and drops the open deletions. |
| Session client | Sends a command. Sends an interrupt. Changes the model or the effort of its current chat, or its instructions. Changes its current chat. Gives the events of the session stream. Closes. |

- A program makes a broker client with the broker URL (`http://...`), the username, the password and its client ID. One process can hold several broker clients.
- Optional parameters: `heartbeat_timeout` (HEARTBEAT_TIMEOUT (45 s)), `reconnect_interval` (RECONNECT_INTERVAL (5 s)), `request_timeout` (REQUEST_TIMEOUT (15 s)), `agent_control_timeout` (AGENT_CONTROL_TIMEOUT (60 s)), `on_connection`.
- The library reads no vault. The program gives the login from its own vault.
- A session client holds one session stream. It connects the stream when the program makes it. It connects again after a heartbeat timeout or a closed stream, until it is closed.
- After each connect, the first event of a session stream is `state`. `connection_state` and `on_connection` give the state of the connection.
- A `404` for a session stream ends its events with `SessionGoneError`. The client does not connect again.
- A `401` ends the events of each stream with `UnauthorizedError`. The connection state is `failed`. The client does not connect again.
- The client tries again after a `503` and when the broker is not reachable.
- An event that breaks the schema comes as `InvalidEvent`. The stream continues.
- The first chat of a new session and a new current chat are a `NewChat` (workspace, model, optional effort, `force`) or an `ExistingChat` (the chat ID).
- A delete call gives nothing for a deletion that is done, and the `Deletion` for an open deletion.
- An error answer raises a subclass of `BrokerError`, e.g. `BusyError`, `ChatInUseError` or `WorkspaceNotFoundError`.
- Close stops the reconnect. The close of a broker client also closes each of its session clients.
- The session client and the broker client wait RECONNECT_INTERVAL (5 s) between two tries to connect.
- To change the session, a program makes a new session client. It closes the old one when the old one expects no more events, or after a timeout of the program.
- A broker client holds one broker stream, with the same reconnect rule. It connects the broker stream at the first read of its events.
- Each stream holds a maximum of STREAM_QUEUE_LIMIT (100) events that the program did not read. At this limit, the library treats the link as broken and drops the connection. It keeps the waiting events.
- After a drop for the limit, the library connects again by the reconnect rule. It connects only after the program has read the waiting events. `last_error` is `StreamQueueFullError`.
- The library waits AGENT_CONTROL_TIMEOUT (60 s) for the answer to start, stop and restart of an agent. Each other request waits REQUEST_TIMEOUT (15 s).

#### 6.1.4 Command line

| Operation | Description |
| --- | --- |
| `run.sh` | Component broker_service. Runs the broker service in the foreground until SIGTERM or SIGINT. |
| `run.sh test` | Each component. Installs the test dependencies and runs the type check (mypy, strict) and the tests. |
| `run.sh test` | Root of the project. Runs `run.sh test` of each component. Then it writes one report with the line coverage of all runs into `.local_assets/coverage/` of the project. |
| `prepare.sh [--dry-run] [--override FILE]` | Host, in the deploy bundle: makes the configuration folder and the deploy folder with `compose.yaml` and `.env`. With `--override FILE`: the override, the service user and the grants files (section 9). |

The `run.sh` of a component keeps its venv in `.local_assets/venv` of the component.

### 6.2 Component interfaces

| Component | Interface | Used by |
| --- | --- | --- |
| api | The routes of section 6.1.1, the check of each message | clients |
| router | The provider and the container of an agent name | api |
| provider | Each operation of section 6.1.1 for one kind of agent: `agent_api` passes it to the agent API (section 6.1.2), `opencode` translates it (section 6.2.1) | router, event proxy |
| container control | Start, stop, restart and inspect a container, and its lifecycle events, through hostops (section 6.2.2) | api, event proxy |
| event proxy | The upstream streams, the client streams, the broker stream | api |
| deletions | Store, repeat, list and drop a deletion | api |
| language | The language of each free text of an agent: the detection and the current language of each session | event proxy |

#### 6.2.1 Provider `opencode`

The provider `opencode` implements the operations of section 6.1.1 with the HTTP API of OpenCode 2.4.2 (`/api/...`, HTTP basic authentication, username `opencode`, password: the OpenCode password of section 8.4). The routes and the shapes come from the OpenAPI document of OpenCode (`/openapi.json`) and from tests on the target host.

| Broker operation | OpenCode |
| --- | --- |
| List the agents | `GET /api/session`, as for the list of the sessions: the agent is `ok` if OpenCode answers. The version is always `""`. |
| List the models | `GET /api/model`: each model as `providerID/id`, e.g. `cloudflare/@cf/openai/gpt-oss-20b`, with its name. DEFAULT_MODEL: `GET /api/model/default`. OpenCode starts the services of a location at the first request after a start or an idle time of about 1 h. It loads the providers in the background, so the list can be partial or empty until the load ends. An empty list gets a new `GET /api/model` each MODEL_POLL (0.5 s) for up to MODEL_LIST_WAIT (10 s), then `503` `agent_unavailable`. A requested model that is not in the list gets a new `GET /api/model` each MODEL_POLL for up to MODEL_WAIT (30 s), then `400` `invalid_setting`. |
| List the efforts | No call. The list is `["auto"]`, and DEFAULT_EFFORT is `auto`. Another effort gives `400` `invalid_setting`. |
| Create a session | The provider makes the session ID: `bs_` and 32 hex digits. A new chat: `POST /api/session` with `location.directory` (OPENCODE_WORKSPACE_ROOT (`/home/opencode/workspace`), the user and the workspace), `model` (`{id, providerID}`), `permissions` (the rules of the tool policy, "Tools") and `metadata.session` (the session data, "Session data"). The chat uses the default agent of OpenCode. A model that is not in the list gives `400` `invalid_setting`. An existing chat: the chat gets the tool policy ("Tools"), then `PATCH /api/session/{chat}` writes `metadata.session`. |
| Change the chat | The session data moves to the new chat. An existing chat gets the tool policy ("Tools") and `metadata.session` with `PATCH /api/session/{chat}`. A new chat is made as for a new session. Then `PATCH /api/session/{chat}` removes `metadata.session` from the chat before. `instructions_sent` becomes false: the model of the new chat did not get the instructions. Each open session stream of the session follows the new chat and gives the event `chat`. |
| Change the settings | `POST /api/session/{chat}/model` with the new model. Instructions that differ from the instructions of the session: `PATCH /api/session/{chat}` with the full `metadata`, the new `instructions` and `instructions_sent` false. `409` `busy` in the state `working`. |
| List sessions | `GET /api/session`, all pages (`cursor.next`), without the child sessions. Each chat in the folder of a user with valid session data in `metadata.session` gives one session. |
| List chats | `GET /api/session` as for the sessions. The chats of a user are the sessions of OpenCode in a folder `<OPENCODE_WORKSPACE_ROOT>/<user ID>/<workspace>`. The folder decides, not the metadata: a chat that another tool made in such a folder is a chat of the user, with `session` `null`. A session of OpenCode in another folder is no chat of a user. |
| Read a session | `GET /api/session/{chat}` of the current chat. The state is `working` while `time.busy` is later than `time.idle`, else `idle`. |
| Delete a session | A `working` chat first gets `POST /api/session/{chat}/interrupt`. The provider checks the state of the chat each INTERRUPT_POLL (0.1 s) for up to INTERRUPT_WAIT (10 s). Then each open session stream gives `notice` `command_dropped` for the running command and `state` `idle`, if it did not give the end of the command yet. A failed interrupt or a turn that does not end gives `503` `agent_unavailable`, and the session stays. Then `PATCH /api/session/{chat}` removes `metadata.session` from the current chat. Each open session stream of the session ends. |
| Delete a chat | `DELETE /api/session/{chat}`. |
| List the workspaces | `GET /api/fs/list?path=<user root>`: each entry with the type `directory` and a valid name of a workspace. `404` gives an empty list. |
| Delete a user | The deletion of each session of the user, then of each chat of the user, as above. Then `POST /api/shell` with `{"command": "rm -rf -- <user root>"}`. The provider checks the folder as for a new folder, for up to USER_DELETE_TIMEOUT (300 s). A folder that is still there gives `503` `agent_unavailable`. The provider refuses the deletion if OPENCODE_WORKSPACE_ROOT is `/`. |
| Session stream | The `state` from `GET /api/session/{chat}` of the current chat; the reply replay from `GET /api/session/{chat}/context`; then the live events of `GET /api/event` with the `sessionID` of the current chat. The replay gives only a turn that ended after the chat became the current chat of the session. A stream of a `working` session with no running command (e.g. after a restart of the broker) takes the command ID from the last user message of the context. |
| Send a command | The ID of the last command of the session (`last_command`) gives `duplicate`. The provider records the command as the running command of the chat. Then `POST /api/session/{chat}/prompt` with `id`: `msg_` and the hex digits of the command ID, and `text`. OpenCode has no system prompt for one session: if the session has instructions that are not empty and `instructions_sent` is not true, the `text` is the instructions, an empty line and the text of the command. After the prompt, the provider writes `last_command` and `instructions_sent` with `PATCH /api/session/{chat}`. OpenCode can drop the instructions when it compacts the context. A refused prompt removes the record. The same ID again gives `409` at OpenCode: the provider answers `duplicate`. `409` `busy` in the state `working`. |
| Interrupt | `POST /api/session/{chat}/interrupt`. |
| Agent stream | `GET /api/event`. OpenCode sends no lifecycle and no log events: the stream gives no event. |
| Start, stop, restart | The container control only (section 6.2.2). OpenCode has no such call. |
| Check a workspace folder | `GET /api/fs/list?path=<folder>`: `200` means that the folder exists, `404` that it does not. Each other answer gives `503` `agent_unavailable`. |
| Make a workspace folder | `POST /api/shell` with `{"command": "mkdir -p -- <folder>"}`: the command makes the user root and the workspace folder. `shlex.quote` makes the folder one word of the command. Then the provider checks the folder and `GET /api/shell/{id}` until the folder exists, the command ends, or FOLDER_WAIT (5 s) is over. The interval is FOLDER_POLL (0.1 s). |
| Configuration | No key: `GET /config` gives an empty list; a key gives `404`. |

| OpenCode event (`/api/event`) | Broker event |
| --- | --- |
| `session.inbox.delivered` | none: `inboxID` gives the command ID of the turn. An item of OpenCode, e.g. the result of a background task (a synthetic item), has no command ID. A stream that opened later has no such event: it uses the running command of the session. |
| `session.execution.started` | `state` `working` |
| `session.step.started`, `session.tool.called` | `status` `activity`. After a `retry`, a `session.step.started` gives no event: the new try has no output yet. |
| `session.retry.scheduled` | `status` `retry` with `attempt`, `retry_at` (from `at`) and the error message |
| `session.text.started`, `session.reasoning.started`, `session.tool.input.started` after a `retry` | `status` `activity` `thinking`: the model answers again |
| `session.text.ended` | none: the last text of the turn |
| `session.execution.succeeded` | `reply` with the last text of the turn; then `state` `idle`. Without a text of the turn, the text comes from the context. A turn without a command gives `notice` `background_result` in place of the `reply`. |
| `session.execution.failed` | `notice` `command_failed` with the error; then `state` `idle` |
| `session.execution.interrupted` | `notice` `command_dropped`; then `state` `idle` |

- The provider keeps no state on disk. The data of a session stays in the metadata of its current chat at OpenCode, the model in the chat.
- The provider keeps the running command of each chat in memory. The end of the turn, a replayed reply of the command at the start of a stream, the deletion of the session and the deletion of the chat remove it.
- The replay reads the last turn from the context. A user message starts a turn. A synthetic item starts a turn only when no turn runs; else it goes into the running turn. A turn runs until an assistant item ends with a `finish` other than `tool-calls`.
- The provider keeps in memory the time of the last background result that a stream got, for each chat. The replay does not give a background result again that a stream got.
- `GET /api/experimental/session/{id}/log?follow=true` gives no live events in OpenCode 2.2.7. The provider does not use it.
- A turn can end with no text, e.g. a model that gives only reasoning: the reply is empty.
- The folder of the user roots is OPENCODE_WORKSPACE_ROOT (`/home/opencode/workspace`). OpenCode accepts a session in a folder that does not exist, but its prompts then give `404`. So the provider checks the folder of a new chat with the API of OpenCode: a missing folder gives `404` `workspace_not_found`. With `force`, the provider makes it first with a shell command of OpenCode, as the user of the container. A folder that is still missing after FOLDER_WAIT (5 s) gives `404` `workspace_not_found`. The provider needs no Docker.
- A workspace is one folder directly below the user root. An empty name, a name with `/`, a first `.` or a control character gives `400` `bad_request`.
- The provider follows the session states and the failures of section 6.1.1. It gives no `stopped`: OpenCode continues each session.
- The provider gives the event `chat` only for a change by a client. It has no failed resume, and it does not see a `/clear`.
- The provider makes one change of the sessions and the chats at a time: a new session, a change of the chat, a change of the settings, a command, the deletion of a session or of a chat. The deletion of a user is a sequence of such changes.
- The provider holds no chat before (section 6.1.1, "Sessions and chats"): no session uses a chat that a list gives with `session` `null`.
- A select and a deletion of a chat accept only a chat in the folder of a user, and no child session of OpenCode (`parentID`): else `404` `not_found`.
- A list of OpenCode with more than PAGE_COUNT_MAX (100) pages gives `503` `agent_unavailable`.
- A list leaves out a chat or a session that does not agree with the schema.
- The running command of a chat ends when the chat becomes the current chat of another session or no session. A stream of a `working` chat takes the command ID from the context only if it is the last command of the session.
- A failed write of `last_command` after an accepted prompt does not refuse the command. The provider keeps the ID in memory.

**Session data.** The metadata of the current chat holds the data of the session in `metadata.session`: `id`, `client`, `user_id`, `tools`, `instructions` (if the client gave them), `instructions_sent`, `last_command` and `selected_at` (the time in ms when the chat became the current chat).

- The provider keeps an index session ID → current chat in memory. It makes the index again from `GET /api/session` at each list, at the first change after its start, and for a session ID that the index does not know.
- A list replaces the index only if no change started, ended or wrote the index during the list: an older snapshot never replaces a newer change.
- The decision about the session of a chat (select, deletion) uses the metadata of the chat, read under the lock of the changes.
- A change of the chat writes the new chat first, then removes the data from the chat before. After a failure between the two writes, two chats can have the data of one session. The chat with the later `selected_at` is the current chat.
- If the second write fails, the change is done: the session has the new chat, the streams follow it, and the answer is `200`. The next change removes the old data.
- The deletion of a session removes its data from each chat that has it. The provider keeps the IDs of deleted sessions in memory while a chat still has their data, e.g. after a failed write. Such a chat never makes the session again, and the next change removes the data.
- A change of the chat, a new session with an existing chat and the deletion of a session run to their end also if the client goes away during the request. So the streams always follow the index.
- To remove the data, the provider writes `metadata.session` `null`: this works if OpenCode replaces the metadata and if it merges it.
- A chat with no valid `metadata.session` has `session` `null`.

**Tools.** OpenCode keeps permission rules for each session. The last rule that matches wins, and the rules of a session come after the rules of the agent. The provider makes the rules of a tool policy:

| Tool policy | Rules |
| --- | --- |
| `allow` `null` | none |
| `allow` with names | deny each action, then allow each name |
| `deny` with names | then deny each name |

- Each session also denies `read` of `*.env` and `*.env.*`. OpenCode asks a person before such a read, and a broker session has no person.
- The tool names are the action names of OpenCode, e.g. `webfetch`, `websearch`, `shell`, `edit`.
- A new chat gets the rules of the tool policy when OpenCode makes it. Each tool policy works for a new chat.
- An existing chat that becomes the current chat of a session gets the rules of the tool policy of the session: `PATCH /api/session/{chat}` with `permissions`. A chat with exactly these rules needs no change. The provider reads the chat again. If the chat does not have exactly these rules, or OpenCode refuses the change with `400`, the provider refuses the chat with `400` `unsupported_tools` and the session keeps its current chat.

##### Known limits

- The provider checks only the names of the folders of the user and of the workspace. It does not detect a symbolic link at these levels, and such a link can point outside the user root (DESIGN-OI-08).
- For a repeated command ID that is not `last_command`, the provider relies on the `409` of OpenCode.
- The provider relies on OpenCode to apply the permission rules that `GET /api/session/{chat}` gives for an existing chat.

#### 6.2.2 Container control

The container control sends each operation to hostops (project maya_hostops) at HOSTOPS_SOCKET. The api and the event proxy use it. It uses the asyncio client of the wheel `maya-hostops-client` (0.0.3, pinned by URL). The protocol is JSON-RPC 2.0; the OpenRPC document of maya_hostops defines it.

| Operation | Method of hostops |
| --- | --- |
| Inspect | `containers.list`. The container is the item with exactly `/<name>` in `Names`; its `State` gives the state. No item: `missing`. |
| Start, stop, restart | `containers.control` with the container and the action |
| Lifecycle events | One `containers.watch` stream for each agent container, merged. Each notification holds one Docker event. The end of one stream ends all. |

- Each request has its own connection. A line of hostops has a maximum of HOSTOPS_LINE_MAX (16 MiB).
- The client waits DOCKER_INSPECT_TIMEOUT (10 s) for a connection and for `containers.list`, and DOCKER_CONTROL_TIMEOUT (55 s) for `containers.control`. `containers.watch` has no time limit.
- Each error of the client gives `503` `agent_unavailable`: a refusal (`-32001`), a failure (`-32002`), invalid parameters (`-32602`), a socket that is not reachable, a time limit, or a line that is not valid. After `-32002` of a start, stop or restart, the engine inspects the container: a missing container gives `404`.
- The container control gives the events `start`, `restart` and `die` (with the exit code) only. hostops removes the command line from each `exec` event.
- hostops needs a grant entry for each method and container: `containers.list`, and `containers.watch` and `containers.control` for each agent container. The grants are in `hostops-grants.override.yaml` of the deployment project.
- hostops identifies the container of the broker by its compose labels. The container needs a read-only rootfs, a user other than root, no GID 0, and `no-new-privileges` (section 9).

## 7. Key flows

### KF-01 — Command to an agent

- **Story, requirements or operations:** `GET /agents/{agent}/sessions/{id}/events`, `POST /agents/{agent}/sessions/{id}/commands`

```mermaid
sequenceDiagram
    participant P as Client program
    participant C as Session client
    participant B as Broker service
    participant A as Claude server
    P->>C: make the session client
    C->>B: GET /agents/a/sessions/s/events
    B->>A: GET /sessions/s/events
    A-->>B: state idle
    B-->>C: state idle
    P->>C: send a command
    C->>B: POST /agents/a/sessions/s/commands
    B->>A: POST /sessions/s/commands
    A-->>B: 202 accepted
    B-->>C: 202 accepted
    A-->>B: state working, status ..., reply, state idle
    B-->>C: state working, status ..., reply, state idle
    C-->>P: the events
```

### KF-02 — Restart of an agent

- **Story, requirements or operations:** `POST /agents/{agent}/restart`, `GET /events`

```mermaid
sequenceDiagram
    participant C as Broker client
    participant S as Session client
    participant B as Broker service
    participant D as hostops
    C->>B: POST /agents/a/restart
    B->>D: containers.control: restart the container of a
    D-->>B: done
    B-->>S: session streams of a closed
    B->>D: containers.list
    D-->>B: the state of the container
    B-->>C: AgentResult
    D-->>B: containers.watch: the event restart
    B-->>C: broker stream: notice lifecycle
    S->>B: GET /agents/a/sessions/s/events (again, until it works)
    B-->>S: state
```

### KF-04 — Change of the current chat

- **Story, requirements or operations:** `GET /agents/{agent}/chats`, `POST /agents/{agent}/sessions/{id}/chat`

```mermaid
sequenceDiagram
    participant C as Session client
    participant B as Broker service
    participant A as Claude server
    C->>B: GET /agents/a/chats?user_id=u
    B->>A: GET /chats?user_id=u
    A-->>B: ChatList
    B-->>C: ChatList
    C->>B: POST /agents/a/sessions/s/chat {chat}
    B->>A: POST /sessions/s/chat {chat}
    A->>A: check: state idle, chat of user u, no other session has it, tool policy applies
    A-->>B: Session with the new current chat
    B-->>C: Session
    A-->>B: event chat (session stream of s)
    B-->>C: event chat, with the name of the agent
```

### KF-05 — Command to OpenCode

- **Story, requirements or operations:** `GET /agents/{agent}/sessions/{id}/events`, `POST /agents/{agent}/sessions/{id}/commands`

```mermaid
sequenceDiagram
    participant C as Session client
    participant B as Broker service
    participant O as OpenCode
    C->>B: GET /agents/opencode/sessions/s/events
    B->>O: GET /api/session/{chat}
    O-->>B: the current chat with the session data
    B->>O: GET /api/session/{chat}/context
    O-->>B: the context
    B->>O: GET /api/event
    B-->>C: state idle
    C->>B: POST /agents/opencode/sessions/s/commands
    B->>O: GET /api/session/{chat}
    O-->>B: the current chat with the session data
    B->>O: POST /api/session/{chat}/prompt
    O-->>B: accepted
    B->>O: PATCH /api/session/{chat}: last_command
    B-->>C: 202 accepted
    O-->>B: session.execution.started, session.step.started, session.execution.succeeded
    B-->>C: state working, status activity, reply, state idle
```

### KF-06 — Start of the broker service

- **Story, requirements or operations:** `run.sh`

```mermaid
sequenceDiagram
    participant B as Broker service
    participant K as Credential daemon
    participant P as PostgreSQL
    participant A as Claude server
    participant O as OpenCode
    participant D as hostops
    B->>B: read the configuration and the local file
    B->>K: get each configured secret
    K-->>B: the secrets
    loop until the database answers
        B->>P: connect, update the schema
    end
    B->>B: open the port
    B->>A: GET /events
    B->>O: GET /api/event
    B->>D: containers.watch for each agent container
    B->>P: read the open deletions
    B->>A: repeat each open deletion
```

### KF-07 — Deletion of a user

- **Story, requirements or operations:** `DELETE /agents/{agent}/users/{user_id}`

```mermaid
sequenceDiagram
    participant C as Client program
    participant B as Broker service
    participant P as PostgreSQL
    participant A as Claude server
    C->>B: DELETE /agents/a/users/u
    B->>P: store the deletion
    B->>A: DELETE /users/u
    alt the agent confirms in DELETION_ANSWER_WAIT
        A-->>B: 204
        B->>P: remove the deletion
        B-->>C: 204
    else no confirmation
        B-->>C: 202 Deletion
        loop until the agent confirms
            B->>A: DELETE /users/u
        end
        A-->>B: 204
        B->>P: remove the deletion
    end
```

## 8. Data model

### 8.1 State

- On disk: no state (DC-01).
- In the database: the open deletions (table `deletions`: ID, agent, kind, target, time of the request, number of tries, last error) and the numbers of the applied schema updates (table `schema_updates`). At the start, the service waits for the database and applies each schema update that is missing. A database with an update of a later version stops the start.
- In memory: the open client streams, the upstream stream of each one, one agent stream for each agent, and the open command and the current language of each session. The provider `opencode`: the index session → current chat, the open session streams and the last command of each session, the IDs of deleted sessions, and the running command and the time of the last background result of each chat (section 6.2.1).

### 8.2 Message schemas

`messages.schema.json` in this repository is the contract (JSON Schema, draft 2020-12). It is package data of the client wheel. Each client and each agent reads it from the installed package with `importlib.resources`, never by a path of a repository. No project keeps a copy.

- `created_at` and `last_modified` are ISO 8601 date-time strings in UTC (`format: date-time`).
- `container_state` is a Docker state: `running`, `exited`, `restarting`, `paused`, `created` or `dead`. It is `missing` when no container exists. The Docker state `removing` is `exited`.
- `agent_state` is `ok` or `unreachable`.
- The events have two definitions. An agent sends the events of the agent API (`AgentApi...Event`). The broker adds `agent`, and the `language` of a reply, a status and a notice, and sends the events of the broker API (`StateEvent` etc.). Each event of the broker API except `ReplyEvent` refers to its event of the agent API. Each one requires `agent`.

### 8.3 Configuration

`config/config.yaml` holds the default values. It holds no secrets.

| Key | Content |
| --- | --- |
| `server.host` | BROKER_HOST: one address, or a list of different addresses |
| `server.port` | BROKER_PORT |
| `log.level` | LOG_LEVEL |
| `agents.<name>.enabled` | `true` or `false`. The broker serves only an enabled agent. |
| `agents.<name>.provider` | `agent_api` or `opencode`. Another value stops the start. |
| `agents.<name>.url` | The local URL of the agent |
| `agents.<name>.container` | The name of the container of the agent |
| `agents.<name>.workspace_root` | The provider `opencode`: OPENCODE_WORKSPACE_ROOT, the folder of the user roots |
| `streams.heartbeat_interval_s` | HEARTBEAT_INTERVAL |
| `streams.queue_limit` | STREAM_QUEUE_LIMIT of the broker |
| `docker.hostops` | HOSTOPS_SOCKET |
| `database.host`, `database.port`, `database.name`, `database.role` | DATABASE_HOST, DATABASE_PORT, DATABASE_NAME, DATABASE_ROLE |
| `deletions.retry_min_s`, `deletions.retry_max_s` | DELETION_RETRY_MIN, DELETION_RETRY_MAX |
| `language.languages`, `language.threshold`, `language.min_words` | LANGUAGES, LANGUAGE_THRESHOLD, LANGUAGE_MIN_WORDS |
| `credentials.vault`, `credentials.socket`, `credentials.secrets` | VAULT, CREDENTIAL_SOCKET, and the system, the key and the environment variable of each secret. The local file gives the vault and the system of each secret |

The client library reads no key of this file. HEARTBEAT_TIMEOUT (45 s), RECONNECT_INTERVAL (5 s), AGENT_CONTROL_TIMEOUT (60 s) and its own STREAM_QUEUE_LIMIT (100) are values of the client library (section 11).

The file holds all settings of the two supported agents, `claude` and `opencode`. A local file (`local.yaml` of `${XDG_CONFIG_HOME:-$HOME/.config}/gustav_agent_broker/`) can change each value of these agents, also `enabled`. It cannot add another agent. A local file cannot add a key. A local value replaces the default value of the same key. The service reads the local file at the start.

The service parses the `credentials` section into typed values at the start. The vault and the system of each secret are empty in `config/config.yaml`: the local file of the host gives them.


Default agents:

| Name | Enabled | Provider | URL | Container |
| --- | --- | --- | --- | --- |
| `claude` | yes | `agent_api` | `http://gustav_claude_server:38444` | `gustav_claude_server` |
| `opencode` | no (a host enables it in `local.yaml`) | `opencode` | `http://opencode:4096` | `opencode` |

Each URL names the container of the agent (DC-02).

### 8.4 Secrets

The broker service gets its secrets from the credential store of maya-creds (wheel 0.0.6, pinned by URL). The process has one store and one preload. At the start, the service makes the store with the preset `CredentialStoreFactory.default(socket=CREDENTIAL_SOCKET)`. In the preload, it reads each configured secret by VAULT, its system and its key. This includes the secrets of a disabled agent.

- The sources are the credential daemon at CREDENTIAL_SOCKET, then the environment variable of the secret, or the file of `<variable>_FILE`.
- A missing secret stops the start.
- The preload removes the variables from the environment of the service. Later reads give the preloaded values.

| Secret | Vault key | Environment variable | Used by |
| --- | --- | --- | --- |
| API login | `username` and `password` | `GUSTAV_AGENT_BROKER_API_USERNAME`, `GUSTAV_AGENT_BROKER_API_PASSWORD` | Broker service |
| OpenCode password | `password` | `GUSTAV_AGENT_BROKER_OPENCODE_PASSWORD` | Provider `opencode` |
| Login at the agent `claude` | `username` and `password` | `GUSTAV_AGENT_BROKER_CLAUDE_USERNAME`, `GUSTAV_AGENT_BROKER_CLAUDE_PASSWORD` | Only the agent `claude` (provider `agent_api`) gets it: HTTP basic authentication in each request to the agent. A `401` of the agent gives `503` `agent_unavailable` |
| Database password | `password` | `GUSTAV_AGENT_BROKER_DATABASE_PASSWORD` | Component deletions: the login of DATABASE_ROLE |

- `config/config.yaml` names no vault and no system. The local file of the host gives them (section 8.3). The start needs them also without the credential daemon.
- A host without the credential daemon gives the secrets in `gustav_agent_broker.env` of the configuration folder, mode 600.
- A host with the credential daemon mounts `/run/maya` read-only with `compose.override.yaml`. Its grants file `maya-creds-vaultkeeper-daemon-grants.override.yaml` grants the whole vault: `secrets.get: [{vault: <vault>}]`. The container has no vault and no vault tool.
- The text form of a login at an agent holds the user name and no password.
- A client project keeps its own copy of the API login in its own vault.

## 9. Deployment

- The target environment: Ubuntu Server 26.04 LTS, Docker Engine with the rootful daemon.
- The broker runs as one Docker container on the target host (DC-02).
- The tag `gustav_agent_broker-vX.Y.Z` runs the image release workflow. It runs the tests of each component, then builds the image `ghcr.io/npstash/gustav_agent_broker:X.Y.Z` and `:latest` from the files of the tag, and pushes both with the token of the repository. The tag version must be the version of `components/broker_service/pyproject.toml`.
- The tag `gustav-agent-broker-client-vX.Y.Z` runs the client release workflow. It runs the tests of the client, then publishes a release with the wheel and `SHA256SUMS`. The tag version must be the version of `components/client/pyproject.toml`. A client project installs the wheel of a release, pinned by URL.
- The image is built from `ubuntu:26.04` with Python 3.14 in a venv. It holds the files of the repository (both components) in `/opt/gustav_agent_broker`. It installs maya-creds and the client of hostops only as their release wheels. It holds no secret and no vault.
- The `Dockerfile` names the base image by tag in `BASE_IMAGE`. The release workflow pulls the tag and builds from its digest. The labels `org.opencontainers.image.base.name` and `org.opencontainers.image.base.digest` of the image hold the tag and the digest. Each build upgrades the apt packages from the live Ubuntu archive.
- The release has the deploy bundle `gustav_agent_broker-deploy-X.Y.Z.tar.gz`, `image-signature.json` and `SHA256SUMS`. The bundle holds `compose.yaml` with the image of its version, `prepare.sh`, the grants files and `image-signature.json`. The workflow signs the image with a GitHub artifact attestation: `image-signature.json` of the release and of the bundle. The daemons of a host accept the container only with it. `deploy.sh` of the deployment project of the host downloads it, checks `SHA256SUMS` and runs `prepare.sh`. The deployment project keeps the version for a rollback.
- A host mounts `/run/maya` read-only at `/run/maya` with `compose.override.yaml`: the sockets of hostops and of the credential daemon. The container has no vault and no vault tool. It has no Docker socket (DC-03).
- The container runs as the service user of the host, if the host names one: `SERVICE_USER` of `config/service.env` beside the override file. Else it runs as the user of `prepare.sh`. `prepare.sh` gives the UID and the GID (`HOST_UID`, `HOST_GID`). The process never runs as root.
- The container has a read-only rootfs and `no-new-privileges`. hostops and the credential daemon refuse a caller without them. HOME is the `tmpfs` `/home/gustav_agent_broker` of the process user. `/tmp` is a `tmpfs` of the process user too.
- Container control: hostops controls the agent containers. The grants of the broker are host values: the host gives `hostops-grants.override.yaml` beside the override file.
- `prepare.sh` makes the configuration folder and the deploy folder `${HOME}/containers/gustav_agent_broker/` with `compose.yaml` and `.env`. With `--override FILE`, it copies FILE as `compose.override.yaml`, reads the service user, and copies the grants files: `hostops-grants.yaml` and `maya-creds-vaultkeeper-daemon-grants.yaml` of the project, and each `.override.yaml` of the folder of FILE, mode 644. It replaces each `${NAME}` with its value in `.env`. The grants files of the project name only the repository that signs the image. It also copies `image-signature.json` of the bundle into the deploy folder.
- A restart of the container does not update the code. A new release and `deploy.sh` do.
- `compose.yaml` of this project defines the container `gustav_agent_broker`, with the restart policy `unless-stopped`. It holds no value of a host.
- The container joins the Docker networks `gustav` and `agents` (DC-02). It publishes no port (DC-04).
- Mounts: the configuration folder of the process user `${HOST_CONFIG_HOME}/gustav_agent_broker/`, read-only, at `~/.config/gustav_agent_broker/` of the container, for the optional `local.yaml` and the secrets. `compose.override.yaml` of a host adds `/run/maya`, read-only.
- The secrets without the credential daemon come from `gustav_agent_broker.env` of the configuration folder (`env_file`, optional).
- `prepare.sh` writes the variables of `compose.yaml` into `.env` of the deploy folder: `HOST_UID`, `HOST_GID` and `HOST_CONFIG_HOME`. Run it as the user that deploys, not as root.
- The service writes its log lines to the standard error output. The image gives the commit, its date and its subject in `GUSTAV_AGENT_BROKER_COMMIT`, `GUSTAV_AGENT_BROKER_COMMIT_DATE` and `GUSTAV_AGENT_BROKER_COMMIT_SUBJECT`.
- The deployment project of the host makes the database and the role of the broker on the PostgreSQL server, with the database password of the vault. The server is a container in the network `gustav`.
- First start on a host: put the secrets into the vault, or into the env file. Then deploy the release with `deploy.sh`.

| Dependency | Container | Use |
| --- | --- | --- |
| Python 3.14, aiohttp | Broker service, client library | HTTP server, HTTP client, SSE |
| jsonschema | Client library | The check of each message against the schema |
| PostgreSQL 19 | Broker service | The open deletions |
| psycopg 3 | Broker service | The client of PostgreSQL |
| cryptography | Broker service | A dependency of maya-creds |
| hostops (maya_hostops), client wheel `maya-hostops-client` 0.0.3 | Broker service | Container control: `containers.list`, `containers.control`, `containers.watch` |
| maya-creds (wheel 0.0.6) | Broker service | Secrets: the credential store, through the credential daemon or the environment |
| maya-creds-vaultkeeper-daemon | Broker service with a vault | Secrets of the granted vault, through CREDENTIAL_SOCKET |
| lingua-language-detector | Broker service | Language of the free texts of each agent |

## 10. Open issues

- **DESIGN-OI-02** — The configuration values of OpenCode that `GET` and `PUT /agents/opencode/config` give ([#4](https://github.com/npstash/gustav_agent_broker/issues/4)).
- **DESIGN-OI-08** — No separation of the users: the broker and the agents trust each client, and the users of one agent share its container and its files ([#16](https://github.com/npstash/gustav_agent_broker/issues/16)).
- **DESIGN-OI-11** — No means that keeps a secret out of a log line or an error text. Each of them can hold the error text of a library, of an agent or of hostops. The design does not ensure that this text holds no secret ([#37](https://github.com/npstash/gustav_agent_broker/issues/37)).

## 11. Default values

| Name | Default | Unit | Configuration key | Meaning |
| --- | --- | --- | --- | --- |
| BROKER_HOST | `0.0.0.0` | — | `server.host` | Address, or list of addresses, that the broker listens on |
| BROKER_PORT | 38443 | — | `server.port` | Port of the broker |
| LOG_LEVEL | `INFO` | — | `log.level` | Lowest level of the log lines of the broker: `ERROR`, `WARNING`, `INFO` or `DEBUG` |
| HEARTBEAT_INTERVAL | 15 | s | `streams.heartbeat_interval_s` | Idle time before a heartbeat line |
| AGENT_REQUEST_TIMEOUT | 10 | s | — | Wait for an answer of an agent |
| DATABASE_HOST | `postgres` | — | `database.host` | Name of the container of PostgreSQL |
| DATABASE_PORT | 5432 | — | `database.port` | Port of PostgreSQL |
| DATABASE_NAME | `gustav_agent_broker` | — | `database.name` | Database of the broker |
| DATABASE_ROLE | `gustav_agent_broker` | — | `database.role` | Role of the broker in PostgreSQL |
| DELETION_ANSWER_WAIT | 10 | s | — | Wait of a delete call for the confirmation of the agent |
| DELETION_RETRY_MIN | 60 | s | `deletions.retry_min_s` | First wait between two tries of a deletion |
| DELETION_RETRY_MAX | 3600 | s | `deletions.retry_max_s` | Longest wait between two tries of a deletion |
| USER_DELETE_TIMEOUT | 300 | s | — | Wait for the deletion of a user at an agent |
| DOCKER_INSPECT_TIMEOUT | 10 | s | — | Wait for the connection to hostops and for the inspect of a container |
| DOCKER_CONTROL_TIMEOUT | 55 | s | — | Wait for start, stop and restart of a container |
| REQUEST_TIMEOUT | 15 | s | — | Wait of the client library for an answer of the broker, except start, stop and restart |
| HEARTBEAT_TIMEOUT | 45 | s | — (value of the client library) | Time with no data after which a client connects again |
| REPLY_REPLAY | 600 | s | agent configuration; — for the provider `opencode` | Maximum age of a reply or a background result that a new stream gets again |
| RECONNECT_INTERVAL | 5 | s | — (value of the client library) | Wait of the session client and the broker client between two tries to connect |
| STREAM_QUEUE_LIMIT | 100 | events | `streams.queue_limit` (broker); value of the client library | Waiting events of a stream at which the side that notices it drops the connection |
| AGENT_CONTROL_TIMEOUT | 60 | s | — (value of the client library) | Wait of the client library for the answer to start, stop and restart of an agent |
| HOSTOPS_SOCKET | `/run/maya/hostops.sock` | — | `docker.hostops` | The socket of hostops |
| HOSTOPS_LINE_MAX | 16 | MiB | — | Maximum of one line of hostops |
| VAULT | empty | — | `credentials.vault` | The name of the vault, e.g. `vault-gustav_agent_broker`. The local file gives it |
| CREDENTIAL_SOCKET | empty | — | `credentials.socket` | The socket of the credential daemon, e.g. `/run/maya/maya-creds-vaultkeeper-daemon.sock`. Empty: no credential daemon, or the socket of `CREDS_TRANSPORT_SOCKET` |
| FOLDER_WAIT | 5 | s | — | The provider `opencode`: maximum wait for a new workspace folder |
| FOLDER_POLL | 0.1 | s | — | The provider `opencode`: interval of the checks of a new workspace folder |
| MODEL_WAIT | 30 | s | — | The provider `opencode`: maximum wait for a requested model that OpenCode does not list |
| MODEL_LIST_WAIT | 10 | s | — | The provider `opencode`: maximum wait for a model list of OpenCode that is empty |
| MODEL_POLL | 0.5 | s | — | The provider `opencode`: interval of the requests of the model list during a wait |
| INTERRUPT_WAIT | 10 | s | — | The provider `opencode`: maximum wait for the end of the turn at the deletion of a working session |
| INTERRUPT_POLL | 0.1 | s | — | The provider `opencode`: interval of the checks of the state during INTERRUPT_WAIT |
| LANGUAGES | `en`, `pl` | — | `language.languages` | Languages of the detection of the free texts; the first is the language of a new session |
| LANGUAGE_THRESHOLD | 0.70 | — | `language.threshold` | Minimum confidence to use the detected language |
| LANGUAGE_MIN_WORDS | 4 | words | `language.min_words` | A shorter text gets the current language of the session |
| DEFAULT_MODEL | each agent defines it | — | — | Model in `ModelList`: the starting value of a client |
| OPENCODE_WORKSPACE_ROOT | `/home/opencode/workspace` | — | `agents.<name>.workspace_root` | The folder of the user roots in the container of OpenCode |
| USER_ID_MAX | 32 | characters | — | Maximum length of a user ID |
| CONTRACT_EVENT_WAIT | 10 | s | — | The contract suites: maximum wait for an event of a session stream, and for the state `idle` after an interrupt |
| PAGE_COUNT_MAX | 100 | pages | — | The provider `opencode`: maximum of pages of `GET /api/session` |
| DEFAULT_EFFORT | each agent defines it; `auto` for the provider `opencode` | — | — | Effort of a new chat that gives none |
