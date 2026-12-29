# Security Policy

## Supported Versions

Only the latest release, or the default branch if there are no releases,
receives security fixes.

## Reporting a Vulnerability

Please do not report security vulnerabilities through public issues, pull
requests, or discussions.

Report them privately through GitHub's private vulnerability reporting:

1. Go to the repository's Security tab.
2. Click **Report a vulnerability**.

If that option is unavailable, please contact me using the email address on
my GitHub profile.

Please include:

- A description of the issue and its potential impact
- Steps to reproduce, or a proof of concept
- Affected version (`metrics_proxy --version` prints it), commit, or configuration

## What to Expect

This is a personal project maintained on a best-effort basis. I aim to
acknowledge reports within 7 days and will keep you updated on progress.
Once a fix is released, you will be credited in the advisory unless you
prefer to remain anonymous.

## System and Scope

This policy covers the entire metrics_proxy repository, including the Go
proxy, configuration handling, metrics parsers, terminal and CSV output,
dependencies, and build and release workflows.

The proxy forwards HTTP requests to an operator-configured LLM server,
primarily LM Studio or Ollama, and records inference metrics. It is intended
for use only on a local network, not for public internet deployment.
It listens on all interfaces unless `proxy_host` is set, and provides no
client authentication.
Network access restrictions are the operator's responsibility.

## Threat Model and Trust Boundaries

The operator controls startup arguments, configuration, the upstream
destination, and the CSV output path. These are trusted administrative
inputs. Remote requests must not gain equivalent control.

Treat client requests, including paths and headers, as untrusted. Consider
both clients that can reach the listening port and malicious websites
attempting to reach it through a local user's browser.

The upstream destination is selected by the operator, but response headers,
payloads, model names, and other returned text are untrusted parser and
output inputs.

Assets include the upstream's models and account operations, proxy and
upstream availability, request and response confidentiality, and the
integrity of terminal output and exported CSV data.

## Security Invariants

- Host validation must occur before forwarding. With restrictive
  `allowed_hosts`, disallowed names must not reach the upstream. This is a
  DNS rebinding control, not client authentication.
- Request targets that are not a path (opaque or asterisk form, or an
  absolute URL without a path) must be rejected before forwarding in every
  configuration, so the path that is checked is the path the upstream sees.
- Paths containing decoded `..` segments, including backslash-separated
  segments, must be rejected before forwarding in every configuration.
- With `forward_management: false`, protected management endpoints and
  their descendants must not reach the upstream, regardless of metering
  settings. Path interpretation differences must not bypass this control.
- With management forwarding disabled, protocol upgrades must not create
  a tunnel around request checks. An h2c-only offer may be removed and the
  request forwarded as ordinary HTTP.
- Client-controlled request targets must not override the configured
  upstream destination.
- Metrics inspection must remain bounded: 16 MiB capture limits, eight
  wrapper hops, and 32 MiB cumulative JSON decoding per document. Malformed
  or oversized input must not cause a panic or bypass these bounds.
- A client that stalls an HTTP transfer for 60 seconds, by sending nothing of
  an unfinished request body or not reading the response, must be
  disconnected and its upstream request ended.
- Untrusted text must not inject terminal controls or forged log lines.
  CSV text cells must retain formula-injection protection, and model names
  in CSV rows must stay bounded (1 KiB before protection).
- Metrics and debug logging must not expose request or response bodies,
  query strings, or user information from request URLs.

## Reportable Findings and Severity Context

Report reachable violations of these boundaries, including management or
upgrade bypasses, DNS rebinding bypasses, unintended forwarding destinations,
parser resource amplification, output injection, and unintended disclosure.
Dependency and workflow vulnerabilities are relevant when they have a
credible impact on this project.

Assess severity using the required configuration, attacker access, user
interaction, and demonstrated impact. Local-network deployment does not
make reachable vulnerabilities harmless. Tests indicate intended behavior;
they are not proof that a control cannot be bypassed.

## Accepted Behavior and Known Limitations

Unauthenticated inference, including inference-triggered model loading, is
intended behavior for clients that can reach the proxy. Explicitly enabling
`forward_management` permits management requests and protocol upgrades.
These behaviors alone are not findings; bypassing configured restrictions
remains reportable.

Host filtering does not stop direct clients using allowed hosts. Setting
`allowed_hosts: ["*"]` disables that filter. The management endpoint list is
not a guarantee that every operation of every upstream is restricted.

The following resource limits are deliberately absent. Their absence is an
accepted risk, not a finding: the proxy is for local networks, and access is
restricted with `proxy_host` or a firewall.

- **Total request duration:** long generations are supported. Stalled
  transfers are ended, but a client that keeps sending or reading a little
  can hold its connection.
- **Request body size:** bodies are streamed to the upstream, not buffered,
  and large image prompts are legitimate.
- **Concurrent requests and connections:** without client authentication, a
  few slow clients could use up a global limit and lock out the others.
- **Stalls on upgraded connections:** upgrades are refused unless
  `forward_management: true` is set.

Other denial of service remains reportable, such as a crash, memory or CPU
use out of proportion to the input, or a way around the stall limit on
ordinary HTTP transfers.

Traffic uses plain HTTP. This is context for assessment, not a blanket
exclusion for confidentiality findings.
