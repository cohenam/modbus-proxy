FROM python:3.15-alpine

COPY setup.py setup.cfg pyproject.toml requirements_dev.txt README.md HISTORY.md LICENSE /src/
COPY src/modbus_proxy.py /src/src/

RUN python -m pip --disable-pip-version-check --no-input --no-cache-dir install "/src[yaml]" && \
    rm /src -r

ENTRYPOINT ["modbus-proxy"]
CMD ["-c", "/config/modbus-proxy.yml"]
