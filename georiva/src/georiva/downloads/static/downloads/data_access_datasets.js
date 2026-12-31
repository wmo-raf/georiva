/**
 * The Download access page's Datasets tab (ADR 0057 §9).
 *
 * The tree starts at the organisation's catalogs and loads a node's children
 * when it is first expanded. Searching or "Restricted only" swaps it for a flat
 * list of matches from the same endpoint, each with its path. Clicking a row
 * opens its detail pane; the arrow only expands. "Select several" turns on
 * checkboxes and the bulk bar, and while it is on a click ticks a row instead.
 * A change that would restrict anything comes back 409 with a confirmation to
 * show, and is re-sent with `confirmed=1` only if the admin confirms.
 *
 * The tree's look, its opening and closing and its keyboard are the shared
 * tree's (core/js/tree.js, loaded before this script; ADR 0059 §2). What is
 * here is Download access's own: building rows from the server's answers, ticking,
 * the bulk bar, the detail pane and the grant dialog.
 */
document.addEventListener('DOMContentLoaded', function () {
    const config = JSON.parse(document.getElementById('gr-access-config').textContent);
    const tree = document.getElementById('gr-access-tree');
    const empty = document.getElementById('gr-access-tree-empty');
    const detail = document.getElementById('gr-access-detail');
    const search = document.getElementById('gr-access-tree-filter');
    const restrictedOnly = document.getElementById('gr-access-restricted-only');
    const bulk = document.getElementById('gr-access-bulk');
    const selectToggle = document.getElementById('gr-access-select');
    const dialog = document.getElementById('gr-access-confirm');
    const selected = new Map();
    let selecting = false;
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

    // GET a JSON answer; on any failure say so and answer null. `superseded`, when
    // given, tells whether a newer request has replaced this one: its answer,
    // or its failure, is then nobody's to hear of, and null too.
    async function getJson(url, superseded) {
        let response;
        try {
            response = await fetch(url, {headers: {Accept: 'application/json'}});
        } catch (error) {
            if (!superseded || !superseded()) {
                failed(null);
            }
            return null;
        }
        const data = await readJson(response);
        if (superseded && superseded()) {
            return null;
        }
        if (!response.ok || !data) {
            failed(data);
            return null;
        }
        return data;
    }

    // A server-rendered Wagtail icon from one of the page's <template>s.
    function icon(name) {
        return document.getElementById('gr-access-icon-' + name).content.cloneNode(true);
    }

    function badge(modifier, iconName, text, title) {
        const span = document.createElement('span');
        span.className = 'gr-badge gr-access-badge--' + modifier;
        if (iconName) {
            span.appendChild(icon(iconName));
        }
        span.appendChild(document.createTextNode(text));
        span.title = title;
        return span;
    }

    // What a row says about access: Restricted (set here, inherited, or a vector's by its u or v), an Open
    // set on purpose below the catalog, and the live grants set on it.
    function badges(node) {
        const box = document.createElement('span');
        box.className = 'gr-badges gr-tree-node__badges';
        if (node.restricted) {
            const here = node.source === node.ref;
            const by = node.restricted_by.length
                ? config.text.restrictedBy.replace('%(names)s', node.restricted_by.join(', '))
                : config.text.inheritedFrom.replace('%(name)s', node.source_name || '');
            box.appendChild(badge(
                here ? 'restricted' : 'restricted-inherited',
                'lock',
                config.text.restricted,
                here ? config.text.setHere : by,
            ));
        } else if (node.own === 'open' && node.kind !== 'catalog') {
            box.appendChild(badge('open', null, config.settingLabels.open, config.text.openHere));
        }
        if (node.grants) {
            box.appendChild(badge(
                'grants',
                'user',
                String(node.grants),
                (node.grants === 1 ? config.text.grantsOne : config.text.grantsMany).replace('%(count)s', node.grants),
            ));
        }
        return box;
    }

    function setTicked(li, node, ticked) {
        if (ticked) {
            selected.set(node.ref, node);
        } else {
            selected.delete(node.ref);
        }
        controls.rowOf(li).querySelector('.gr-access-node__check').checked = ticked;
        controls.rowOf(li).classList.toggle('gr-access-node--ticked', ticked);
        updateBulk();
    }

    function nodeRow(node, level) {
        const li = document.createElement('li');
        li.setAttribute('role', 'treeitem');
        li.setAttribute('aria-level', String(level));
        li.setAttribute('aria-selected', String(activeRef === node.ref));
        li.tabIndex = -1;
        li.dataset.ref = node.ref;
        li.node = node;

        const row = document.createElement('div');
        row.className = 'gr-tree-node';
        if (activeRef === node.ref) {
            row.classList.add('gr-tree-node--active');
        }

        const toggle = document.createElement('button');
        toggle.type = 'button';
        toggle.className = 'gr-tree-node__toggle';
        toggle.tabIndex = -1;
        toggle.setAttribute('aria-hidden', 'true');
        if (node.children_url) {
            toggle.appendChild(icon('arrow'));
        } else {
            toggle.disabled = true;
        }
        row.appendChild(toggle);

        const box = document.createElement('input');
        box.type = 'checkbox';
        box.className = 'gr-access-node__check';
        box.tabIndex = -1;
        box.checked = selected.has(node.ref);
        box.setAttribute('aria-label', node.name);
        box.addEventListener('change', function () {
            setTicked(li, node, box.checked);
        });
        row.appendChild(box);
        if (box.checked) {
            row.classList.add('gr-access-node--ticked');
        }

        const kind = document.createElement('span');
        kind.className = 'gr-tree-node__kind';
        kind.title = config.kindLabels[node.kind];
        kind.appendChild(icon(node.kind));
        row.appendChild(kind);

        const label = document.createElement('span');
        label.className = 'gr-tree-node__label';
        const name = document.createElement('span');
        name.className = 'gr-tree-node__name';
        name.textContent = node.name;
        label.appendChild(name);
        if (node.path && node.path.length) {
            const path = document.createElement('span');
            path.className = 'gr-tree-node__path';
            path.textContent = node.path.join(' › ');
            label.appendChild(path);
        }
        row.appendChild(label);
        row.appendChild(badges(node));

        li.appendChild(row);

        if (node.children_url) {
            // Filled by `loadBranch` the first time the shared tree opens it.
            const children = document.createElement('ul');
            children.setAttribute('role', 'group');
            children.hidden = true;
            li.appendChild(children);
            li.setAttribute('aria-expanded', 'false');
        }
        return li;
    }

    // A branch's rows are fetched the first time it opens.
    async function loadBranch(li, branch) {
        if (li.loaded) {
            return true;
        }
        const data = await getJson(li.node.children_url);
        if (!data) {
            return false;
        }
        const level = Number(li.getAttribute('aria-level')) + 1;
        data.nodes.forEach(function (child) {
            branch.appendChild(nodeRow(child, level));
        });
        li.loaded = true;
        return true;
    }

    // A click, Enter or Space on a row: tick it while selecting, else open it.
    function activate(li) {
        if (selecting) {
            setTicked(li, li.node, !selected.has(li.node.ref));
        } else {
            showDetail(li.node.ref, li.node.detail_url);
        }
    }

    // Enter always opens the detail pane; a click or Space ticks while selecting.
    const controls = window.grTree.attach(tree, {
        load: loadBranch,
        onActivate: function (li, how) {
            if (how === 'enter') {
                showDetail(li.node.ref, li.node.detail_url);
            } else {
                activate(li);
            }
        },
    });

    // Numbers the requests for one place on the page: answers can come back in any order, and only
    // the newest is shown. Each call starts a request and gives its `superseded`.
    function requestCounter() {
        let latest = 0;
        return function () {
            latest += 1;
            const mine = latest;
            return function () { return mine !== latest; };
        };
    }

    const startTreeLoad = requestCounter();
    const startDetailLoad = requestCounter();

    async function loadTree() {
        const superseded = startTreeLoad();
        const params = new URLSearchParams();
        if (search.value.trim()) {
            params.set('q', search.value.trim());
        }
        if (restrictedOnly.checked) {
            params.set('restricted', '1');
        }
        const data = await getJson(config.nodesUrl + (params.toString() ? '?' + params : ''), superseded);
        if (!data) {
            return;
        }
        // What was open stays open: a save reloads the tree, and the admin is
        // usually working deep inside it. Document order opens parents first.
        const open = Array.from(tree.querySelectorAll('li[aria-expanded="true"]')).map(function (li) {
            return li.dataset.ref;
        });
        tree.replaceChildren();
        tree.classList.toggle('gr-tree--flat', Boolean(data.flat));
        data.nodes.forEach(function (node) {
            tree.appendChild(nodeRow(node, 1));
        });
        empty.hidden = data.nodes.length > 0;
        for (const ref of open) {
            const li = tree.querySelector('li[data-ref="' + ref + '"]');
            if (li) {
                await controls.expand(li);
            }
            if (superseded()) {
                return;
            }
        }
        controls.resetTabStop();
    }

    async function showDetail(ref, url) {
        const superseded = startDetailLoad();
        activeRef = ref;
        activeDetailUrl = url;
        tree.querySelectorAll('li[role="treeitem"]').forEach(function (li) {
            const active = li.dataset.ref === ref;
            li.setAttribute('aria-selected', String(active));
            controls.rowOf(li).classList.toggle('gr-tree-node--active', active);
        });
        const response = await fetch(url);
        const pane = await response.text();
        if (superseded()) {
            return;
        }
        if (!response.ok) {
            failed(null);
            return;
        }
        detail.innerHTML = pane;
    }

    // -- Selecting several --

    function setSelecting(on) {
        selecting = on;
        tree.classList.toggle('gr-access-tree--selecting', on);
        if (selectToggle) {
            selectToggle.hidden = on;
        }
        if (!on) {
            selected.clear();
            tree.querySelectorAll('.gr-access-node__check').forEach(function (box) {
                box.checked = false;
            });
            tree.querySelectorAll('.gr-access-node--ticked').forEach(function (row) {
                row.classList.remove('gr-access-node--ticked');
            });
        }
        updateBulk();
    }

    function updateBulk() {
        if (!bulk) {
            return;
        }
        bulk.hidden = !selecting;
        document.getElementById('gr-access-bulk-count').textContent =
            config.text.selected.replace('%(count)s', selected.size);
        const anyCatalog = Array.from(selected.values()).some(function (node) {
            return node.kind === 'catalog';
        });
        bulk.querySelectorAll('[data-bulk-setting], #gr-access-bulk-grant').forEach(function (button) {
            button.disabled = selected.size === 0;
        });
        bulk.querySelector('[data-bulk-setting="inherit"]').disabled = selected.size === 0 || anyCatalog;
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
        document.getElementById('gr-access-bulk-done').addEventListener('click', function () {
            setSelecting(false);
        });
    }
    if (selectToggle) {
        selectToggle.addEventListener('click', function () {
            setSelecting(true);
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
        // The answer may come after "A group" was chosen, or another email typed: it is about neither.
        const person = grantDialog.querySelector('input[name="grantee"][value="person"]').checked;
        if (!data || !person || document.getElementById('gr-grant-email').value.trim() !== email) {
            return;
        }
        found.textContent = data.found
            ? config.text.found.replace('%(email)s', data.email)
            : data.error || config.text.notFound;
        found.hidden = false;
        setCreating(!data.found && !data.error);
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

    // The filter asks the server: matches come back as a flat list, each with its path.
    window.grTree.onFilter(search, loadTree);
    restrictedOnly.addEventListener('change', loadTree);

    /**
     * Open the tree down to the node the page was asked to select (`?node=`,
     * the Collection page's link) and show its detail.
     */
    async function selectInitialNode(initial) {
        for (const ref of initial.path) {
            const li = tree.querySelector('li[data-ref="' + ref + '"]');
            if (li) {
                await controls.expand(li);
            }
        }
        await showDetail(initial.ref, initial.detailUrl);
        const li = tree.querySelector('li[data-ref="' + initial.ref + '"]');
        if (li) {
            controls.rowOf(li).scrollIntoView({block: 'nearest'});
        }
    }

    loadTree().then(function () {
        if (config.initialNode) {
            selectInitialNode(config.initialNode);
        }
    });
});
