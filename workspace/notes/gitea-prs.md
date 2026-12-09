---
name: af-gitea-prs
description: "Agent Fleet workspace: opening a pull request on the deployment's own Gitea (git.3fun.space and any other self-hosted Git host the deployment configured) — the tea CLI and its transparent auth, pushing a branch, creating and updating a PR, the one Gitea endpoint that answers 405, and what to do when there is no Gitea connection at all. Read before pushing a branch or opening, editing or merging a PR on a self-hosted Git host."
user-invocable: false
---
# Pull requests on the deployment's Gitea

Read when: you are about to push a branch or open, edit, comment on or merge a pull request on
a **self-hosted Gitea** (this deployment's is `git.3fun.space`), or a `tea` / `gh` command failed
against one.

`gh` does nothing here: it speaks to `api.github.com` only. `tea` is the Gitea client, and in
this workspace it is **already logged in** — nothing to configure, no `tea login add`:

```sh
cd ~/repos/<repo>          # tea reads the instance from the repo's origin remote
tea whoami                 # the user the stored token belongs to
```

The `tea` on `PATH` is a wrapper (`/usr/local/bin/tea`, the real binary is
`/usr/local/libexec/tea`). On every call it takes the token from the same credential helper git
uses (Console → Connections → Git hosting) and writes `~/.config/tea/config.yml` when that token
changed. Two consequences worth knowing:

- **A rotated token needs no action** — the next `tea` call picks it up.
- **No Gitea connection means no login**, and `tea` says so plainly. Do not invent a token, do
  not write `~/.config/tea/config.yml` by hand, and do not paste a token into a command line
  (it lands in shell history and in `ps`). Ask the user to connect the host in the Console.

## The normal shape of "open a PR"

```sh
cd ~/repos/<repo>
git switch -c <branch>                       # in your own working copy, never someone else's
git commit -am "<type>(<scope>): <summary>"  # the repo's own convention wins
git push -u origin HEAD                      # the credential helper authenticates this
tea pr create --base <base> --head <branch> --title "<title>" --description "<body>"
```

`tea pr create` with no arguments opens an interactive prompt; with `--title`/`--description`
it is non-interactive, which is what a session wants. Options that matter: `--base`,
`--head`, `--title`, `--description`, `--description-file` (read the body from a file — use it
for anything with newlines), `--draft`, `--assignees`, `--labels`, `--milestone`.

Then, once the PR exists:

```sh
tea pr <number>            # show it, including the checks
tea pr list --state open
tea pr edit <number> --title "<new title>"        # also: --description, --add-labels, --remove-labels
tea pr review <number>     # list reviews; comment with `tea pr comment <number> "<text>"`
tea pr merge <number> --style squash --title "<title>" --message "<body>" --delete-branch
tea pr close <number>      # without merging
```

`tea api` reaches anything the CLI does not wrap, with the same login already applied:

```sh
tea api /repos/<owner>/<repo>/pulls/<n>/reviews
tea api -X POST /repos/<owner>/<repo>/issues/<n>/comments -d '{"body":"..."}'
```

## Things that bite

- **Deleting a branch by REST answers 405** on this Gitea (`DELETE /repos/…/git/refs/heads/<b>`
  and `POST /repos/…/branches/<b>` both). Use `git push origin --delete <branch>`, or
  `tea pr merge --delete-branch`. Measured 2026-12-09.
- **The repository is private.** A URL-shaped clone without credentials fails; the credential
  helper is what makes `git clone https://<gitea>/…` work inside the workspace, and it is why
  `AF_GIT_EXTRA_HOSTS` names the host.
- **A push is an authenticated write with the connection's rights.** That token may be an
  administrator's (this deployment's is). Merging is a decision, not a cleanup step: merge when
  the user asked for the change to land, not to make a branch disappear.
- **Every push is a public act in the user's history.** Run the repository's own secret scan
  before pushing where it has one; never push a file you have not looked at to a host you cannot
  unpublish.
- **`tea` needs a repository context for repo-scoped commands** — run it inside the working copy.
  Outside one, only the deployment's first configured host is logged in, and `tea whoami` /
  `tea login list` still work.
- **SSH remotes work** (`git@host:owner/repo.git`): the wrapper reads the host from either an
  `https://` or an scp-style remote.

## When there is no `tea` at all

An older image, or a deployment that chose not to ship it: `curl` against the Gitea API is the
fallback, taking the token from the helper so it never reaches argv:

```sh
tok=$(printf 'protocol=https\nhost=git.3fun.space\n\n' | git credential fill | sed -n 's/^password=//p')
curl -sS -X POST -H "Authorization: token $tok" -H 'Content-Type: application/json' \
  -d '{"head":"<branch>","base":"main","title":"…","body":"…"}' \
  https://git.3fun.space/api/v1/repos/<owner>/<repo>/pulls
```

The same shape answers issues (`/issues`), comments, reviews and the merge endpoint
(`POST /repos/<owner>/<repo>/pulls/<n>/merge` with `{"Do":"squash"}`).
