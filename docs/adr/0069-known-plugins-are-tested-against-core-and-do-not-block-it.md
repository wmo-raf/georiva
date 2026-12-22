# Known plugins are tested against core, and do not block it

## Status

accepted

## Context

A plugin lives in its own repository, and core's CI ran core's tests only. A core change could break a plugin without
anybody finding out until its tests were run by hand or a page failed in a running stack (#934). Two cases: the return
shape of an internal writer changed under CHIRPS' test fakes and stayed broken on `main`; an admin URL name was removed
that the Forti publisher reversed.

## Decision

1. **The known plugins are a declared list**, the matrix in `.github/workflows/plugins.yml`: the five the organisation
   maintains. A plugin on nobody's list is not checked.

2. **The check runs in core's CI**, on every pull request that changes more than documentation and on every push to
   `main`, against each plugin's default branch. The person who can still change the core side is the one who sees it.
   The run on `main` is the baseline: a plugin red there too was not broken by the pull request.

3. **It reports; it does not block.** Its jobs are not required checks, and it is a workflow of its own so that a red
   plugin does not hold back the images CI publishes from `main`. If it blocked, a deliberate change to what a plugin
   relies on could never merge first: the plugin's fix needs the new core, and the new core would need the fix.

4. **A plugin is installed as a server installs it**, by `install-plugins` (ADR 0035), and mounted read-only. Each
   plugin is alone in its job, so one that stops Django starting does not hide the others. The job runs the plugin's own
   tests, the missing-migration check, and the guards that judge whatever is installed. One difference is deliberate: the job
   also writes the package metadata a site install leaves out, because plugins' tests read their own version from it.

5. **Core checks what a plugin imports from it** (`core/tests/test_plugin_core_imports.py`). It reads the plugin's
   source, so an import inside a function is caught in a plugin whose tests never reach it, or that has none.

6. **What a plugin may rely on is written down**, in `docs/plugins/what-a-plugin-may-rely-on.md`.

## Alternatives considered

**A schedule in each plugin's CI against core's `main`.** Needs the same workflow kept in five repositories, and tells
the plugin's owner after the merge rather than the author before it. It can be added beside this one; the forecast
viewer already tests against core's published `main` image on its own pull requests.

**A required check.** See decision 3. Worth revisiting once the contract has settled and a red job is rare.

**Testing the plugins' release tags.** Those are what servers run, but a plugin's fix would leave the job red until its
next release.

## Consequences

- A pull request can show a red job its author did not cause, when a plugin's own default branch is broken.
- The guard sees imported names, not attributes read off an imported module, URL names, or how a function is called. Only a plugin's tests see those.
- A plugin that reads its own version from its package metadata passes here and finds none on a server.
- A plugin with no tests (`georiva-source-cds` today) is checked for its imports, its migrations and that it loads.
