"""The router: the agent that a URL names, with its provider and its container."""
from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass

from gustav_agent_broker_client.models import Provider

from . import logs
from .config import ConfigError
from .agent_api import AgentApiProvider
from .opencode import OpencodeProvider
from .provider import AgentProvider, BasicLogin
from .settings import AgentSettings, Settings

log = logs.get("router")

type ProviderFactory = Callable[[AgentSettings, Settings], AgentProvider]
# The agent that gets the claude login of the broker.
CLAUDE_AGENT: str = "claude"


def factories(opencode_password: str | None = None,
              claude_login: BasicLogin | None = None) -> dict[Provider, ProviderFactory]:
    """The factories of the providers. The provider opencode needs the password of OpenCode.

    The provider agent_api sends ``claude_login`` with each request to the agent ``claude``, if it is given.
    """
    def _agent_api(agent: AgentSettings, settings: Settings) -> AgentProvider:
        login = claude_login if agent.name == CLAUDE_AGENT else None
        return AgentApiProvider(agent=agent.name, url=agent.url, request_timeout=settings.agent_request_timeout,
                                login=login)

    made: dict[Provider, ProviderFactory] = {Provider.AGENT_API: _agent_api}
    if opencode_password is not None:
        password = opencode_password

        def _opencode(agent: AgentSettings, settings: Settings) -> AgentProvider:
            return OpencodeProvider(agent.name, agent.url, password, settings.agent_request_timeout,
                                    agent.workspace_root or "/home/opencode/workspace", settings.reply_replay)
        made[Provider.OPENCODE] = _opencode
    return made


FACTORIES: dict[Provider, ProviderFactory] = factories()


@dataclass(frozen=True)
class AgentEntry:
    """One agent: its name, the name of its provider, its container and the provider object."""
    name: str
    provider_name: Provider
    container: str
    provider: AgentProvider


class Router:
    def __init__(self, entries: Iterable[AgentEntry]):
        self._entries = {entry.name: entry for entry in entries}

    def get(self, name: str) -> AgentEntry | None:
        return self._entries.get(name)

    @property
    def entries(self) -> list[AgentEntry]:
        return list(self._entries.values())


def build(settings: Settings, factories: Mapping[Provider, ProviderFactory] = FACTORIES) -> Router:
    """Make the router of the configured agents.

    A disabled agent is not served: it is not in the router, so a call for it gives 404.
    An unknown provider name is a start error (ConfigError). An agent with a known provider
    that has no factory (e.g. opencode without its password) is skipped with a WARNING, so that the other agents
    stay usable.
    """
    entries: list[AgentEntry] = []
    for agent in settings.agents:
        if not agent.enabled:
            log.info("The agent %s is disabled.", agent.name)
            continue
        try:
            provider = Provider(agent.provider)
        except ValueError:
            raise ConfigError(f"the agent {agent.name} has the unknown provider {agent.provider}") from None
        factory = factories.get(provider)
        if factory is None:
            log.warning("The provider %s is not available: no password or not implemented. The agent %s is not "
                        "available.", provider.value, agent.name)
            continue
        entries.append(AgentEntry(agent.name, provider, agent.container, factory(agent, settings)))
    return Router(entries)
