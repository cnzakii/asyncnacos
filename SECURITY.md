# Security policy

Security fixes are provided for the latest released version.

## Reporting a vulnerability

Do not report a suspected vulnerability in a public issue.
[Report it privately through GitHub Security Advisories](https://github.com/cnzakii/asyncnacos/security/advisories/new).
Include the affected version, the Nacos server version, a minimal reproducer,
the impact, and any known workaround.

## Trust boundary

`asyncnacos` trusts the Nacos servers it is configured to reach and the address
server that lists them. Content from them is validated as data: configuration
content is returned as text and never evaluated, and instance metadata is
returned as strings.

Credentials passed to the authentication providers are sent only to the
configured servers, are never logged, and are not written to the local
snapshot directory. Use TLS when the network between the client and the
servers is not trusted.
