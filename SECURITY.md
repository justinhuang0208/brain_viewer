# Security

## Reporting a vulnerability

Use **Security → Report a vulnerability** on GitHub if the button is available.
Otherwise, request a private contact channel in a [new issue](https://github.com/justinhuang0208/brain_viewer/issues/new).
Include only the request for a private channel. Keep technical details private.
Once a private channel is available, share the commit or package version, OS, impact,
and reproduction steps with fictional data. Never send credentials or personal results.

For an exposed BRAIN account, stop the affected client and worker, use the platform's
account recovery and session controls, and contact BRAIN support. Rotate affected
secrets, including Telegram tokens. Removing a file from the current branch leaves
older commits, tags, logs, forks and existing downloads intact.

## Local trust boundary

- Run the stdio server as your own user in a trusted environment. Any connected client
  can request actions with the permissions of the local process and signed-in account.
  Review tool calls before login, refresh, simulation, queue changes and notifications.
  An active worker can immediately consume quota for queued jobs.
- Only use automation and data your account is authorized to access. Installing the
  software does not enable API privileges. Keep private results out of unapproved
  model prompts, notifications and logs.
- Keep the data home and backups private (0700 for directories, 0600 for secrets).
  They may include plaintext credentials, cookies, Persona URLs, job history, strategy
  files and .env settings. Keep them outside shared folders, Git and client workspaces.
- Only migrate trusted local state. Legacy sessions use Python pickle. A malicious
  session file can execute code when loaded. For an unknown source, start with an
  empty private home and sign in directly. Never install session files from a download.
- Use a separate, narrow BRAIN_MCP_WORKSPACE for inputs and exports. Avoid pointing
  the workspace at the home directory. Stop old workers and pollers before switching
  installations. Never run two copies of a queue.
