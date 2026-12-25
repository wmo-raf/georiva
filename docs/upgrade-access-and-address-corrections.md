# After the access and address corrections (#1083): stored rows to repair

Read this when you upgrade an instance to the release holding #1083. The bugs were in who can enter an organisation, what
address it answers on, and what the Download access page shows. Three of them left rows behind that the upgrade does not
correct by itself: **hostnames**, **accounts that share an email**, and **members who cannot enter the admin**.

**What was tested.** Every snippet on this page, and the repairs by command or snippet, are covered by tests on a small test
database. Nothing here has been run against real data.

The snippets are pasted into a shell. Those named "find" change nothing:

```bash
docker compose exec georiva georiva shell
```

## Hostnames no organisation answers on

An organisation's hostname is written when it is created. Three bugs stored, or allowed, one that does not work:

1. **`sync_site_domains` run twice**, when the new domain is under the old one: `kenya.georiva.example.org` became
   `kenya.georiva.georiva.example.org`.
2. **`GEORIVA_BASE_DOMAIN` with capital letters, or a dot at its end**, when an organisation was created. Hostnames are looked up
   in lower case, so every page of it is a 404. The setting itself is now read in lower case.
3. **An organisation with the slug `s3`.** Requests to `s3.<base domain>` go to object storage. The slug is now refused.

### Find them

First check that `GEORIVA_BASE_DOMAIN` is right. Then:

```python
from georiva.organisations.models import Organisation
from georiva.organisations.provisioning import resolve_base_domain

base = resolve_base_domain()
for o in Organisation.objects.select_related("site"):
    expected = base if o.site.is_default_site else f"{o.slug}.{base}"
    if o.site.hostname != expected or o.slug == "s3":
        print(o.slug, "is on", o.site.hostname, "| expected", expected)
```

An organisation you put on another domain on purpose is listed too: leave it. One with the slug `s3` is always listed, repaired
or not.

### Repair

The commands are run outside the shell. The base domain here is `georiva.example.org`. What `sync_site_domains` does, and the DNS
and TLS it needs, is under "Base domain" in [the deployment guide](../deploy/README.md#settings-to-know-about).

- **Moved twice:** `--from` takes everything after the organisation's own name. After more than two runs the name repeats more often:

  ```bash
  docker compose exec georiva georiva sync_site_domains --from georiva.georiva.example.org
  ```

- **Capitals, or a dot at the end:** `--from` takes the domain you already use:

  ```bash
  docker compose exec georiva georiva sync_site_domains --from georiva.example.org
  ```

- **The slug `s3`:** a slug cannot be changed, and its files stay under it. Give the organisation another hostname, in the shell.
  Later changes of domain keep it:

```python
from georiva.organisations.models import Organisation

site = Organisation.objects.get(slug="s3").site
site.hostname = "s3-met.georiva.example.org"
site.full_clean()
site.save()
```

Then run the first snippet again.

## Accounts that share an email

"Add member" accepted an email that already had an account. An email shared by two active accounts finds neither, so nobody can
grant to that person or add them. New duplicates are refused in the admin, but those already stored stay.

### Find them

```python
from django.contrib.auth import get_user_model
from django.db.models import Count
from django.db.models.functions import Lower

accounts = get_user_model().objects.filter(is_active=True).exclude(email="")
shared = accounts.values(address=Lower("email")).annotate(n=Count("pk")).filter(n__gt=1)
for address in shared.values_list("address", flat=True):
    for user in accounts.filter(email__iexact=address).order_by("pk"):
        member_of = list(user.organisation_memberships.values_list("organisation__slug", flat=True))
        granted_by = list(user.download_grants.values_list("organisation__slug", flat=True))
        in_groups = list(user.access_groups.values_list("name", flat=True))
        print(address, "|", user.username, "| member of", member_of, "| grants", granted_by, "| groups", in_groups)
```

### Repair

Decide with the person which account to keep: the one they sign in with, or whose API keys their scripts use. Then:

1. The instance admin opens the other account under **Settings → Users** and unticks **Active**. It can no longer sign in and its
   API keys stop working. The email now finds the account that was kept.
2. Give the kept account what the snippet printed for the other: **Add member** in each organisation it was a member of, and its
   grants and access groups from each organisation's **Download access** page.

Then run the snippet again: it lists active accounts only.

## Members who cannot enter the admin

When the instance admin changed the **User** of an existing membership, the new person did not get the permissions a member has, and
was sent back to the sign-in page.

### Find them

```python
from georiva.core.groups import DATA_MANAGERS_GROUP
from georiva.organisations.models import OrganisationMembership

members = OrganisationMembership.objects.exclude(user__is_superuser=True)
shut_out = list(members.exclude(user__groups__name=DATA_MANAGERS_GROUP))
for m in shut_out:
    print(m.user.username, "in", m.organisation.slug)
```

Somebody you took out of the Data Managers group on purpose is listed too.

### Repair

In the same shell, for all of them. For one only, open and save that membership in the admin instead:

```python
for m in shut_out:
    m.save()
```

The person who was on the membership before keeps the Data Managers group. Without a membership it opens no organisation's data.

## Nothing to repair, but worth a look

- **Members who still hold grants or groups of their own organisation**, from when they were a data user. These give a member
  nothing more, but apply again if the membership ends, and could not be taken away before. An org admin can now end them on the
  person's page, opened from **All grants** or from the group:

```python
from django.db.models import F
from georiva.downloads.models import AccessGroupMembership, DownloadGrant

for g in DownloadGrant.objects.filter(user__organisation_memberships__organisation=F("organisation")):
    print(g.organisation.slug, "|", g.user.email, "| grant on", g.node)
for m in AccessGroupMembership.objects.filter(user__organisation_memberships__organisation=F("group__organisation")):
    print(m.group.organisation.slug, "|", m.user.email, "| in the group", m.group.name)
```

- **The last day of a grant** was shown a day late. What is stored was right, and so was the day it ended. If someone set an end a day
  early to make up for that, the grant does end a day early: make it again.
- **Vectors whose u or v is Restricted** were already held back at download. The Download access page now shows them as Restricted.
- **The download log** called a deleted account "Anonymous". Rows now say "Deleted account", except old ones that recorded nothing to
  tell the two apart: those say "Anonymous or deleted account", and cannot be repaired.
