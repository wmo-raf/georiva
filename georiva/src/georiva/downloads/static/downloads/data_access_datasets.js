/**
 * The Data access page's Datasets tab (ADR 0057 §9).
 *
 * The tree starts at the organisation's catalogs and loads a node's children
 * when it is first expanded. Searching or "Restricted only" swaps it for a flat
 * list of matches from the same endpoint. Selecting a node's name loads its
 * detail pane; ticking nodes selects them for one bulk change. A change that
 * would restrict anything comes back 409 with a confirmation to show, and is
 * re-sent with `confirmed=1` only if the admin confirms.
 */
document.addEventListener('DOMContentLoaded', function () {
    const config = JSON.parse(document.getElementById('gr-access-config').textContent);
    const tree = document.getElementById('gr-access-tree');
    const empty = document.getElementById('gr-access-tree-empty');
    const detail = document.getElementById('gr-access-detail');
    const search = document.getElementById('gr-access-search');
    const restrictedOnly = document.getElementById('gr-access-restricted-only');
    const bulk = document.getElementById('gr-access-bulk');
    const dialog = document.getElementById('gr-access-confirm');
    const selected = new Map();
    let activeRef = null;
    let activeDetailUrl = null;

    // A response's JSON body, or null when it has none: a login page after the
    // session ended, a proxy's error page. Never throws.
    async function readJson(response) {
        const type = response.headers.get('Content-Type') || '';
        if (type.indexOf('application/json') === -1) {
            return null;
        }
        return response.json().catch(function () { return null; });
    }

    function failed(data) {
        window.alert((data && data.error) || config.text.failed);
    }

    // GET a JSON answer; on any failure say so and answer null.
    async function getJson(url) {
        let response;
        try {
            response = await fetch(url, {headers: {Accept: 'application/json'}});
        } catch (error) {
            failed(null);
            return null;
        }
        const data = await readJson(response);
        if (!response.ok || !data) {
            failed(data);
            return null;
        }
        return data;
    }

    function nodeRow(node) {
        const li = document.createElement('li');
        li.setAttribute('role', 'treeitem');
        li.dataset.ref = node.ref;

        const row = document.createElement('div');
        row.className = 'gr-access-node';

        const toggle = document.createElement('button');
        toggle.type = 'button';
        toggle.className = 'gr-access-node__toggle';
        toggle.textContent = '▸';
        toggle.disabled = !node.children_url;
        toggle.setAttribute('aria-label', node.name);
        row.appendChild(toggle);

        if (config.canChange) {
            const box = document.createElement('input');
            box.type = 'checkbox';
            box.checked = selected.has(node.ref);
            box.setAttribute('aria-label', node.name);
            box.addEventListener('change', function () {
                if (box.checked) {
                    selected.set(node.ref, node);
                } else {
                    selected.delete(node.ref);
                }
                updateBulk();
            });
            row.appendChild(box);
        }

        const name = document.createElement('button');
        name.type = 'button';
        name.className = 'gr-access-node__name';
        name.textContent = node.name;
        name.addEventListener('click', function () {
            showDetail(node.ref, node.detail_url);
        });
        row.appendChild(name);

        if (node.path && node.path.length) {
            const path = document.createElement('span');
            path.className = 'gr-access-node__path';
            path.textContent = node.path.join(' / ');
            row.appendChild(path);
        }

        const own = document.createElement('span');
        own.className = 'gr-access-node__own';
        // A catalog has nothing above it: unset means Open, not "inherits".
        own.textContent = node.own
            ? config.settingLabels[node.own]
            : node.kind === 'catalog' ? config.settingLabels.open : config.text.inherits;
        row.appendChild(own);

        if (node.restricted) {
            const lock = document.createElement('span');
            lock.className = 'gr-access-node__lock';
            lock.appendChild(document.getElementById('gr-access-lock-icon').content.cloneNode(true));
            lock.title = config.text.restricted;
            row.appendChild(lock);
        }

        li.appendChild(row);
        if (activeRef === node.ref) {
            row.classList.add('gr-access-node--selected');
        }

        if (node.children_url) {
            const children = document.createElement('ul');
            children.setAttribute('role', 'group');
            children.hidden = true;
            li.appendChild(children);
            li.setAttribute('aria-expanded', 'false');
            let loaded = false;
            async function setExpanded(open) {
                if (!loaded) {
                    const data = await getJson(node.children_url);
                    if (!data) {
                        return;
                    }
                    data.nodes.forEach(function (child) {
                        children.appendChild(nodeRow(child));
                    });
                    loaded = true;
                }
                children.hidden = !open;
                li.setAttribute('aria-expanded', String(open));
                toggle.textContent = open ? '▾' : '▸';
            }
            // Lets the page open the tree down to a node it was asked to select.
            li.expand = function () {
                return setExpanded(true);
            };
            toggle.addEventListener('click', function () {
                setExpanded(children.hidden);
            });
        }
        return li;
    }

    async function loadTree() {
        const params = new URLSearchParams();
        if (search.value.trim()) {
            params.set('q', search.value.trim());
        }
        if (restrictedOnly.checked) {
            params.set('restricted', '1');
        }
        const data = await getJson(config.nodesUrl + (params.toString() ? '?' + params : ''));
        if (!data) {
            return;
        }
        // What was open stays open: a save reloads the tree, and the admin is
        // usually working deep inside it. Document order opens parents first.
        const open = Array.from(tree.querySelectorAll('li[aria-expanded="true"]')).map(function (li) {
            return li.dataset.ref;
        });
        tree.replaceChildren();
        data.nodes.forEach(function (node) {
            tree.appendChild(nodeRow(node));
        });
        empty.hidden = data.nodes.length > 0;
        for (const ref of open) {
            const li = tree.querySelector('li[data-ref="' + ref + '"]');
            if (li && li.expand) {
                await li.expand();
            }
        }
    }

    async function showDetail(ref, url) {
        activeRef = ref;
        activeDetailUrl = url;
        tree.querySelectorAll('.gr-access-node--selected').forEach(function (row) {
            row.classList.remove('gr-access-node--selected');
        });
        tree.querySelectorAll('li[data-ref="' + ref + '"] > .gr-access-node').forEach(function (row) {
            row.classList.add('gr-access-node--selected');
        });
        const response = await fetch(url);
        if (!response.ok) {
            failed(null);
            return;
        }
        detail.innerHTML = await response.text();
    }

    function updateBulk() {
        if (!bulk) {
            return;
        }
        bulk.hidden = selected.size === 0;
        document.getElementById('gr-access-bulk-count').textContent =
            config.text.selected.replace('%(count)s', selected.size);
        const anyCatalog = Array.from(selected.values()).some(function (node) {
            return node.kind === 'catalog';
        });
        bulk.querySelector('[data-bulk-setting="inherit"]').disabled = anyCatalog;
    }

    function confirmRestrict(html) {
        document.getElementById('gr-access-confirm-body').innerHTML = html;
        return new Promise(function (resolve) {
            const yes = document.getElementById('gr-access-confirm-yes');
            const no = document.getElementById('gr-access-confirm-no');
            let settled = false;
            // Settles once, however the dialog ends: Yes, No, Escape (`cancel`)
            // or any other close. Only Yes is a confirmation, so a dismissed
            // change is never re-sent by a later answer.
            function done(answer) {
                if (settled) {
                    return;
                }
                settled = true;
                yes.removeEventListener('click', onYes);
                no.removeEventListener('click', onNo);
                dialog.removeEventListener('cancel', onDismiss);
                dialog.removeEventListener('close', onDismiss);
                if (dialog.open) {
                    dialog.close();
                }
                resolve(answer);
            }
            function onYes() { done(true); }
            function onNo() { done(false); }
            function onDismiss() { done(false); }
            yes.addEventListener('click', onYes);
            no.addEventListener('click', onNo);
            dialog.addEventListener('cancel', onDismiss);
            dialog.addEventListener('close', onDismiss);
            dialog.showModal();
        });
    }

    async function setAccess(refs, setting, confirmed) {
        const body = new URLSearchParams();
        refs.forEach(function (ref) {
            body.append('nodes', ref);
        });
        body.set('setting', setting);
        if (confirmed) {
            body.set('confirmed', '1');
        }
        const response = await fetch(config.setUrl, {
            method: 'POST',
            headers: {'X-CSRFToken': config.csrfToken, Accept: 'application/json'},
            body: body,
        });
        const data = await readJson(response);
        if (response.status === 409 && data && data.confirm) {
            if (await confirmRestrict(data.confirm)) {
                return setAccess(refs, setting, true);
            }
            return false;
        }
        if (!response.ok || !data) {
            failed(data);
            return false;
        }
        await loadTree();
        if (activeDetailUrl) {
            await showDetail(activeRef, activeDetailUrl);
        }
        return true;
    }

    detail.addEventListener('submit', function (event) {
        const form = event.target.closest('.gr-access-setting-form');
        if (!form) {
            return;
        }
        event.preventDefault();
        const choice = form.querySelector('input[name="setting"]:checked');
        if (choice) {
            setAccess([form.dataset.ref], choice.value, false);
        }
    });

    if (bulk) {
        bulk.querySelectorAll('[data-bulk-setting]').forEach(function (button) {
            button.addEventListener('click', async function () {
                if (await setAccess(Array.from(selected.keys()), button.dataset.bulkSetting, false)) {
                    selected.clear();
                    updateBulk();
                    await loadTree();
                }
            });
        });
        document.getElementById('gr-access-bulk-clear').addEventListener('click', function () {
            selected.clear();
            updateBulk();
            loadTree();
        });
    }

    // -- Grants: the dialog, revoking in the pane, following an inherited grant --

    const grantDialog = document.getElementById('gr-access-grant');
    let grantRefs = [];

    async function refreshDetail() {
        if (activeDetailUrl) {
            await showDetail(activeRef, activeDetailUrl);
        }
    }

    function openGrantDialog(refs, names) {
        if (!grantDialog) {
            return;
        }
        grantRefs = refs;
        const form = document.getElementById('gr-access-grant-form');
        form.reset();
        setGrantee('person');
        document.getElementById('gr-grant-found').hidden = true;
        document.getElementById('gr-grant-error').hidden = true;
        document.getElementById('gr-access-grant-title').textContent =
            config.text.grantTo.replace('%(names)s', names.join(', '));
        grantDialog.showModal();
    }

    // A grant goes to a person (found by email) or to an access group: only
    // the chosen half is enabled, so only it is posted.
    function setGrantee(kind) {
        const toGroup = kind === 'group';
        const personRow = document.getElementById('gr-grant-person-row');
        const groupRow = document.getElementById('gr-grant-group-row');
        personRow.hidden = toGroup;
        document.getElementById('gr-grant-email').disabled = toGroup;
        groupRow.hidden = !toGroup;
        document.getElementById('gr-grant-group').disabled = !toGroup;
        document.getElementById('gr-grant-found').hidden = true;
        setCreating(false);
    }

    function setCreating(creating) {
        const fieldset = document.getElementById('gr-grant-create');
        fieldset.hidden = !creating;
        fieldset.disabled = !creating;
    }

    async function findPerson() {
        const email = document.getElementById('gr-grant-email').value.trim();
        const found = document.getElementById('gr-grant-found');
        if (!email) {
            return;
        }
        const data = await getJson(config.findUserUrl + '?' + new URLSearchParams({email: email}));
        if (!data) {
            return;
        }
        found.textContent = data.found
            ? config.text.found.replace('%(email)s', data.email)
            : config.text.notFound;
        found.hidden = false;
        setCreating(!data.found);
    }

    async function submitGrant(event) {
        event.preventDefault();
        const form = event.target;
        const body = new URLSearchParams(new FormData(form));
        grantRefs.forEach(function (ref) {
            body.append('nodes', ref);
        });
        const response = await fetch(config.grantUrl, {
            method: 'POST',
            headers: {'X-CSRFToken': config.csrfToken, Accept: 'application/json'},
            body: body,
        });
        const data = await readJson(response);
        const error = document.getElementById('gr-grant-error');
        if (!response.ok || !data) {
            if (data && data.no_account) {
                document.getElementById('gr-grant-found').textContent = config.text.notFound;
                document.getElementById('gr-grant-found').hidden = false;
                setCreating(true);
            }
            error.textContent = (data && data.error) || config.text.failed;
            error.hidden = false;
            return;
        }
        grantDialog.close();
        selected.clear();
        updateBulk();
        await loadTree();
        await refreshDetail();
    }

    if (grantDialog) {
        document.getElementById('gr-grant-find').addEventListener('click', findPerson);
        document.getElementById('gr-grant-email').addEventListener('change', findPerson);
        document.getElementById('gr-access-grant-form').addEventListener('submit', submitGrant);
        grantDialog.querySelectorAll('input[name="grantee"]').forEach(function (radio) {
            radio.addEventListener('change', function () {
                setGrantee(radio.value);
            });
        });
        document.getElementById('gr-grant-cancel').addEventListener('click', function () {
            grantDialog.close();
        });
        document.getElementById('gr-access-bulk-grant').addEventListener('click', function () {
            const nodes = Array.from(selected.values());
            openGrantDialog(
                nodes.map(function (node) { return node.ref; }),
                nodes.map(function (node) { return node.name; }),
            );
        });
    }

    detail.addEventListener('click', function (event) {
        const grantButton = event.target.closest('[data-grant-nodes]');
        if (grantButton) {
            openGrantDialog([grantButton.dataset.grantNodes], [grantButton.dataset.grantNames]);
            return;
        }
        const nodeLink = event.target.closest('a[data-node-ref]');
        if (nodeLink) {
            event.preventDefault();
            showDetail(nodeLink.dataset.nodeRef, nodeLink.dataset.detailUrl);
        }
    });

    detail.addEventListener('submit', async function (event) {
        const form = event.target.closest('.gr-grant__revoke');
        if (!form) {
            return;
        }
        event.preventDefault();
        const response = await fetch(form.action, {
            method: 'POST',
            headers: {'X-CSRFToken': config.csrfToken, Accept: 'application/json'},
        });
        const data = await readJson(response);
        if (!response.ok || !data) {
            failed(data);
            return;
        }
        await refreshDetail();
    });

    let searchTimer = null;
    search.addEventListener('input', function () {
        clearTimeout(searchTimer);
        searchTimer = setTimeout(loadTree, 250);
    });
    restrictedOnly.addEventListener('change', loadTree);

    /**
     * Open the tree down to the node the page was asked to select (`?node=`,
     * the Access tab's "Manage access" link) and show its detail.
     */
    async function selectInitialNode(initial) {
        for (const ref of initial.path) {
            const li = tree.querySelector('li[data-ref="' + ref + '"]');
            if (li && li.expand) {
                await li.expand();
            }
        }
        await showDetail(initial.ref, initial.detailUrl);
        const row = tree.querySelector('li[data-ref="' + initial.ref + '"] > .gr-access-node');
        if (row) {
            row.scrollIntoView({block: 'nearest'});
        }
    }

    loadTree().then(function () {
        if (config.initialNode) {
            selectInitialNode(config.initialNode);
        }
    });
});
