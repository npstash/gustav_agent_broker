# Releases

## broker_service 0.1.1 — 2026-12-16 — dcafaa1192db

### Functional changes
- The configuration has no key `streams.heartbeat_timeout_s`. The broker did not use this key.

## broker_service 0.1.0 — 2026-12-14 — 6f2150d8f127

### Functional changes
- A session is the work of one client and one user with one agent. Each session has one current chat.
- A session keeps its ID, its tool policy and its instructions when the current chat changes.
- A client names the user in each call that needs a user.
- A client can list the chats of a user, select a chat as the current chat and delete a chat.
- The folder of a chat is `<workspace root>/<user>/<workspace>`. With `force`, the broker makes the folders.
- A chat that another session holds gives 409 `chat_in_use`.
- The session stream sends the event `chat` at each change of the current chat.
- The deletion of a session in the state `working` first stops the command, with the notice `command_dropped`.
- The deletion of a session keeps its chat.
- A change of the chat runs to its end also when the client cancels the request.

## client 0.1.0 — 2026-12-14 — 6f2150d8f127

### Functional changes
- The client library supports sessions with a current chat, chats and users of the broker 0.1.0.
- The fake broker and the contract suite include the rules of chats and users.

## broker_service 0.0.5 — 2026-12-14 — 1d15adf26fd2

### Functional changes
- A client can give instructions for the agent with a new session and in the session settings.
- The provider opencode puts the instructions in front of the first command, and again after a change.
- An agent can give the language of a status or of a notice. The broker keeps this language.

### Bug fixes
- A short English status text gets the language `en`, not the language of the session.

## client 0.0.3 — 2026-12-13 — af1bf3eade2a

### Functional changes
- A new session and the session settings accept instructions for the agent.
- A status and a notice of an agent can have a language.

## broker_service 0.0.4 — 2026-12-11 — 64d0b3906907

### Functional changes
- The broker uses maya-auth 0.0.5. It needs a credential daemon with the socket protocol of that version.

## broker_service 0.0.3 — 2026-12-11 — 158ca3d836fc

### Functional changes
- The broker controls the agent containers through the JSON-RPC protocol of hostops (`gustaw-hostops-client` 0.0.1).

## client 0.0.2 — 2026-12-11 — cdfce6d843c6

### Functional changes
- The wheel contains a verified fake broker and the contract suite of the broker API for the tests of a client.

## broker_service 0.0.2 — 2026-12-11 — bdb1f06a8b39

### Functional changes
- The broker controls the agent containers only through hostops. The Docker socket mode is removed.
- The configuration names the vault and the system of each secret, not a vault entry.
- The broker reads each configured secret at the start. A missing secret stops the start.
- The broker uses maya-auth 0.0.3.

## broker_service 0.0.1 — 2026-12-10 — 3c16654084be

### Functional changes
- One HTTPS API with a login for the agents Claude server and OpenCode.
- Sessions with a model, an effort, a tool policy and a workspace.
- An event stream for each session and one broker stream, with a heartbeat.
- The broker detects the language of each free text of an agent.
- The broker starts, stops and restarts the agent containers.
- The broker gets its secrets from the credential store of maya-auth.
- A release gives a container image and a deploy bundle.

## client 0.0.1 — 2026-12-10 — 3c16654084be

### Functional changes
- The wheel `gustaw-agent-broker-client` with the typed client of the broker API: a broker client and session clients.
- The message schema is package data of the wheel.
- The event streams connect again after a failure.
- The dependencies are only `aiohttp` and `jsonschema`.
