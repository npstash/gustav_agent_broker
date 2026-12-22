# Image of the broker service.
# The build context is the root of the repository: the release workflow builds from the files of the tag.
# .dockerignore keeps git data and local files out. The image holds no secret and no vault.
# maya-creds and the client of hostops come as release wheels, pinned by URL in requirements.txt.
# A host mounts the socket folder /run/gustav of the credential daemon and hostops (compose.override.yaml of the host).
# The base image floats: ARG BASE_IMAGE names it by tag. The release workflow pulls the tag and gives
# BASE_IMAGE with the digest of the pulled image, so the label gustav.base.image records the digest.
# Each build upgrades the apt packages from the live Ubuntu archive. For fixes of OS packages, release again.
ARG BASE_IMAGE=ubuntu:26.04
FROM ${BASE_IMAGE}
ARG BASE_IMAGE
LABEL gustav.base.image=${BASE_IMAGE}
# The release workflow sets BUILD_TIME at each build: each later step runs again, and apt upgrades the packages.
ARG BUILD_TIME=unknown
LABEL gustav.build.time=${BUILD_TIME}

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1 \
    PATH=/opt/venv/bin:$PATH

# Python 3.14 in a venv.
# /usr/bin/pebble of the base image is not used: the removal removes its findings.
# The archive server can fail to deliver a file: apt retries each download.
RUN printf 'Acquire::Retries "10";\nAcquire::http::Timeout "120";\nAcquire::https::Timeout "120";\n' > /etc/apt/apt.conf.d/80-retries \
    && apt-get update -q --error-on=any \
    && apt-get upgrade -y -q \
    && apt-get install -y --no-install-recommends python3 python3-venv ca-certificates \
    && rm -f /usr/bin/pebble \
    && rm -rf /var/lib/apt/lists/* \
    && python3 -m venv /opt/venv

COPY . /opt/gustav_agent_broker
WORKDIR /opt/gustav_agent_broker/components/broker_service
# requirements.txt has the editable installs of the component client and of this component.
# The service finds config/ from its source folder, so it must stay an editable install.
# The service does not use pip at run time: the removal removes pip and its vendored copies from the image.
RUN pip install -r requirements.txt \
    && python -m pip uninstall -y -q pip

# compose.yaml sets the user of the container and its HOME, a tmpfs.

# Declared here, not at the top: each RUN after an ARG depends on its value, and a new commit would rebuild each layer.
ARG GUSTAV_AGENT_BROKER_COMMIT=unknown
ARG GUSTAV_AGENT_BROKER_COMMIT_DATE=
ARG GUSTAV_AGENT_BROKER_COMMIT_SUBJECT=
ENV GUSTAV_AGENT_BROKER_COMMIT=${GUSTAV_AGENT_BROKER_COMMIT}
ENV GUSTAV_AGENT_BROKER_COMMIT_DATE="${GUSTAV_AGENT_BROKER_COMMIT_DATE}" \
    GUSTAV_AGENT_BROKER_COMMIT_SUBJECT="${GUSTAV_AGENT_BROKER_COMMIT_SUBJECT}"
ENTRYPOINT ["python", "-m", "gustav_agent_broker_service"]
