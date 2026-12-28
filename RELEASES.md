# Releases

## gustav-agent-broker-service 0.2.0 — 2026-12-28 — ce4d44bd539a

### Functional changes
- The field `user` and the query parameter `user` are `user_id` in the broker API and in the agent API. The old names are removed. Update each client and each agent at the same time.
- The provider `opencode` does not find the sessions of earlier versions. Their chats stay, with no session.
- `DELETE /agents/{agent}/users/{user_id}` deletes the sessions, the chats and the workspace folders of a user.
- `GET /agents/{agent}/workspaces?user_id=` lists the workspaces of a user, also a workspace with no chat.
- The broker stores each deletion of a user, a chat or a session and repeats it until the agent confirms it, also after a restart. A delete call answers `202` with the open deletion if the agent does not confirm it in 10 s. Before, an agent that was not reachable gave `503`.
- `GET /deletions` lists the open deletions. `DELETE /deletions/{id}` drops one.
- The broker needs a PostgreSQL database. Give the keys `database.*` and the secret `database_password`. The start waits for the database.
- An agent with the agent API needs the operations `GET /workspaces` and `DELETE /users/{user_id}`.

## gustav-agent-broker-client 0.2.0 — 2026-12-28 — ce4d44bd539a

### Functional changes
- The field and the parameter `user` are `user_id` in each message, model and call. The old names are removed.
- New calls: `list_workspaces`, `delete_user`, `list_deletions` and `drop_deletion`.
- `delete_session` and `delete_chat` give the open `Deletion`, or `None` for a deletion that is done.
- New error `DatabaseUnavailableError` for `503` `database_unavailable`.
- The contract suites and the fake broker have the workspaces, the deletion of a user and the open deletions.

## gustav-agent-broker-service 0.1.5 — 2026-12-28 — de66aa633203

### Functional changes
- The release signs the image with a GitHub artifact attestation, `image-signature.json`. `prepare.sh` copies it into the deploy folder.
- The host mounts `/run/maya` in place of `/run/gustav`: the sockets of the host daemons moved. Change the mount in `compose.override.yaml` and `credentials.socket`.
- The default of `docker.hostops` is `/run/maya/hostops.sock`. The broker uses the client wheel `maya-hostops-client` 0.0.3.
- The labels `org.opencontainers.image.base.name`, `org.opencontainers.image.base.digest` and `org.opencontainers.image.created` replace the labels `gustav.base.image` and `gustav.build.time`.

## gustav-agent-broker-service 0.1.4 — 2026-12-22 — d057faaf97b2

### Functional changes
- The broker uses the wheel maya-creds 0.0.6 in place of maya-auth.
- The credential daemon is `maya-creds-vaultkeeper-daemon`. Its socket is `/run/gustav/maya-creds-vaultkeeper-daemon.sock`. Set `credentials.socket` to this path.
- The environment variable of the default socket is `CREDS_TRANSPORT_SOCKET`. The broker does not read `AUTH_TRANSPORT_SOCKET`.
- The grants file of the credential daemon is `maya-creds-vaultkeeper-daemon-grants.yaml`, and its override is `maya-creds-vaultkeeper-daemon-grants.override.yaml`. `prepare.sh` and the deploy bundle do not use the old file names.

## gustav-agent-broker-service 0.1.3 — 2026-12-21 — d02e49e6054f

### Functional changes
- The broker serves HTTP with no TLS. The certificate, the TLS key and the command `run.sh cert` are removed. The configuration has no key `cert.file` and no secret `tls_private_key`.
- The container is in the Docker network `gustav` and has no host network. It publishes no port.
- The default URLs of the agents name their containers: `http://gustav_claude_server:38444` and `http://opencode:4096`.
- The broker logs in to the agent `claude` with HTTP basic authentication. The new secrets `claude_username` and `claude_password` give the login.

## gustav-agent-broker-client 0.1.2 — 2026-12-21 — d02e49e6054f

### Functional changes
- The broker client connects with HTTP. It has no parameter `cert_file`, no error `BrokerTlsError` and no function `client_context`.
- The verified fake of the broker runs with HTTP. The package `testing` has no `make_tls_files` and no `TlsFiles`, and the wheel has no extra `testing`. `run_broker_contract` has no parameter `cert_file`.

## gustav-agent-broker-service 0.1.2 — 2026-12-19 — 3ce023ded5f6

### Functional changes
- The project has the new name gustav. The image is `ghcr.io/npstash/gustav_agent_broker`, and the service, its environment variables and its folders use the name `gustav_agent_broker`.

## gustav-agent-broker-client 0.1.1 — 2026-12-19 — 3ce023ded5f6

### Functional changes
- The wheel has the new name `gustav-agent-broker-client`, and its Python package is `gustav_agent_broker_client`.

## gustav-agent-broker-service 0.1.1 — 2026-12-16 — aea39d882bdb

### Functional changes
- The configuration has no key `streams.heartbeat_timeout_s`. The broker never used this key.

## gustav-agent-broker-service 0.1.0 — 2026-12-14 — 111c05470e8a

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

## gustav-agent-broker-client 0.1.0 — 2026-12-14 — 1d15adf26fd2

### Functional changes
- The client library supports sessions with a current chat, chats and users of the broker 0.1.0.
- The fake broker and the contract suite include the rules of chats and users.

## gustav-agent-broker-service 0.0.5 — 2026-12-14 — af1bf3eade2a

### Functional changes
- A client can give instructions for the agent with a new session and in the session settings.
- The provider opencode puts the instructions in front of the first command, and again after a change.
- An agent can give the language of a status or of a notice. The broker keeps this language.

### Bug fixes
- A short English status text gets the language `en`, not the language of the session.

## gustav-agent-broker-client 0.0.3 — 2026-12-13 — 922951ccad41

### Functional changes
- A new session and the session settings accept instructions for the agent.
- A status and a notice of an agent can have a language.

## gustav-agent-broker-service 0.0.4 — 2026-12-11 — 158ca3d836fc

### Functional changes
- The broker uses maya-auth 0.0.5. It needs a credential daemon with the socket protocol of that version.

## gustav-agent-broker-service 0.0.3 — 2026-12-11 — cdfce6d843c6

### Functional changes
- The broker controls the agent containers through the JSON-RPC protocol of hostops (`gustav-hostops-client` 0.0.1).

## gustav-agent-broker-client 0.0.2 — 2026-12-11 — bdb1f06a8b39

### Functional changes
- The wheel contains a verified fake broker and the contract suite of the broker API for client tests.

## gustav-agent-broker-service 0.0.2 — 2026-12-11 — 3c16654084be

### Functional changes
- The broker controls the agent containers only through hostops. It has no Docker socket mode.
- The configuration names the vault and the system of each secret, not a vault entry.
- The broker reads each configured secret at the start. A missing secret stops the start.
- The broker uses maya-auth 0.0.3.

## gustav-agent-broker-service 0.0.1 — 2026-12-10 — f3153f151b97

### Functional changes
- The broker gives one HTTPS API with a login for the agents Claude server and OpenCode.
- A session has a model, an effort, a tool policy and a workspace.
- The broker gives an event stream for each session and one broker stream, with a heartbeat.
- The broker detects the language of each free text of an agent.
- The broker starts, stops and restarts the agent containers.
- The broker gets its secrets from the credential store of maya-auth.
- A release gives a container image and a deploy bundle.

## gustav-agent-broker-client 0.0.1 — 2026-12-10 — f3153f151b97

### Functional changes
- The wheel `gustav-agent-broker-client` gives a typed client of the broker API: a broker client and session clients.
- The wheel contains the message schema as package data.
- The event streams connect again after a failure.
- The client needs only the packages `aiohttp` and `jsonschema`.
