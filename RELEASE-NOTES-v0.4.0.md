# Hurdly Core v0.4.0

Hurdly Core can load portable configuration, subscriptions, and management credentials directly from the process environment. Mounted files remain supported.

- Start with `hurdly run --config-env` to read a Base64-encoded portable JSON configuration from `HURDLY_CONFIG_BASE64`. Validate it with `hurdly check --config-env`.
- Use `env_base64` in a subscription source to name the variable containing its encoded URL or inline payload.
- Supply control, event, and metrics tokens through their existing `_FILE` settings, plain environment variables, or `_BASE64` settings. Select one input per token role.

See the [Docker gateway guide](https://github.com/d1ys3nk0/hurdly-core/blob/v0.4.0/app/docs/docker-gateway.md) for deployment details.
