# Agent Broker

One API for several coding agents. A client selects an agent and a session in each call.

- Design: [sdd/DESIGN.md](sdd/DESIGN.md)
- Put the agents into the Docker network `agents`. The broker reaches them only through its gateway; the agents cannot
  reach the broker.

## Tests

Test plan: [sdd/STP.md](sdd/STP.md)
