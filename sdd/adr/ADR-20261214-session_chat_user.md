# ADR-20261214-session_chat_user: Sessions, chats and users

- SDD template version: 2
- ADL entry: `20261214-01` in [ADL.md](../ADL.md)
- Name: Nestor
- Commit: 1d15adf26fd2
- Status: Accepted

## Context

A session of the broker API is a stored chat of one agent. The session owns its workspace, its model and its effort. The workspace does not change for the life of the session. The API has no users.

Several front ends use the agents, e.g. the voice code. The voice code has several users. Each front end and each user needs an own agent session. A user wants to continue an earlier chat, or to start a new chat, in the same session. Each user needs an own folder for the workspaces.

## Decision

The broker API separates the session and the chat, and adds users.

- A session (`Session`) has `id`, `agent`, `client`, `user`, `state`, `tools` and `chat`. `chat` is the current chat. The tool policy and the instructions belong to the session. A session has exactly one current chat. The session ID never changes.
- A chat (`Chat`) has `id`, `agent`, `user`, `workspace`, `workspace_path`, `model`, `effort`, `title`, `created_at`, `last_modified` and `session`. `session` is the ID of the session that has the chat as current chat, or null. A chat keeps its workspace for its whole life. A chat is the current chat of at most one session.
- A user ID is 1 to 32 characters of `a-z`, `0-9`, `_` and `-`. The client names the user in each call that needs one. The broker and the agents do not check who the client is. The client ID is not a security measure.
- The folder of a chat is `<workspace root of the agent>/<user>/<workspace>`. A workspace is one folder directly below the user root. The user root is not a workspace. `force` makes the user root and the workspace folder.
- `POST /agents/{agent}/sessions` takes `client`, `user`, `tools`, `instructions`, and for the first chat either `chat` or `workspace`, `model`, `effort` and `force`.
- `GET /agents/{agent}/chats?user=` gives the chats of one user.
- `POST /agents/{agent}/sessions/{id}/chat` selects the current chat: an existing chat, or a new chat. `409` `busy` while a command runs. `409` `chat_in_use` for a chat of another session. `404` for a chat that does not exist or belongs to another user.
- `PUT .../sessions/{id}/settings`: `model` and `effort` change the current chat; `instructions` change the session.
- `DELETE /agents/{agent}/chats/{chat}` deletes a chat. `409` `chat_in_use` if a session has it. The deletion of a session keeps its chat.
- `GET .../sessions?client=` gets the optional filter `user`.
- The session stream gets the event `chat` with the new current chat at each change: a select by a client, `/clear` of the agent, a new chat after a failed resume. A stream does not get it at its start. The stream, the replay, the duplicate check of the command ID and the language stay with the session.
- The agent API mirrors these operations and the event `chat`.
- Provider `opencode`: a chat is a session of OpenCode. The provider makes the session ID. The data of the session is in the metadata of the current chat and moves with it.

## Consequences

- The broker API and the agent API change in a way that is not compatible. The broker service 0.1.0 and the client library 0.1.0 replace the earlier versions.
- All clients and agents must change together: the Claude server, the voice code and the security scanner. The contract suites, the verified fake of the broker API and `messages.schema.json` of the client library are their contract.
- Nothing separates the users on the agent side. The users of one agent share its container and its files until each user has an own agent container ([#16](https://github.com/npstash/gustav_agent_broker/issues/16)).
- The chats of earlier versions directly below the workspace root are not chats of a user. No list gives them.
- Provider `opencode`: an existing chat gets the tool policy of the session only if OpenCode changes the permission rules of the chat. Else the provider refuses the chat. This is not verified with OpenCode 2.4.2.
