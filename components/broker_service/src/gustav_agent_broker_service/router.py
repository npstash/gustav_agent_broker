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


def factories(opencode_password: str, claude_login: BasicLogin | None = None) -> dict[Provider, ProviderFactory]:
    """The factories of the providers.

    The provider opencode needs the password of OpenCode: its factory raises ConfigError for an empty password.
    The provider agent_api sends ``claude_login`` with each request to the agent ``claude``, if it is given.
    """
    def _agent_api(agent: AgentSettings, settings: Settings) -> AgentProvider:
        login = claude_login if agent.name == CLAUDE_AGENT else None
        return AgentApiProvider(agent=agent.name, url=agent.url, request_timeout=settings.agent_request_timeout,
                                login=login)

    def _opencode(agent: AgentSettings, settings: Settings) -> AgentProvider:
        if not opencode_password:
            raise ConfigError(f"the agent {agent.name} needs the password of OpenCode, and the password is empty")
        return OpencodeProvider(agent=agent.name, url=agent.url, password=opencode_password,
                                request_timeout=settings.agent_request_timeout,
                                workspace_root=agent.workspace_root or "/home/opencode/workspace",
                                reply_replay=settings.reply_replay)

    return {Provider.AGENT_API: _agent_api, Provider.OPENCODE: _opencode}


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


def build(settings: Settings, factories: Mapping[Provider, ProviderFactory]) -> Router:
    """Make the router of the configured agents.

    A disabled agent is not served: it is not in the router, so a call for it gives 404.
    Each of these is a start error (ConfigError) for an enabled agent: an unknown provider name, a provider that
    has no factory, and a provider without the secret that it needs.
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
            raise ConfigError(f"the provider {provider.value} of the agent {agent.name} is not implemented")
        entries.append(AgentEntry(name=agent.name, provider_name=provider, container=agent.container,
                                  provider=factory(agent, settings)))
    return Router(entries)
