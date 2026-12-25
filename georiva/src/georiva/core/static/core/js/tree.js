/**
 * The tree of Catalogs, Collections and Variables: the behaviour shared by the
 * Catalogs index and the Download access page (ADR 0059 §2). The look is in
 * core/css/tree.css.
 *
 * It works on markup, wherever the markup came from:
 *
 *   <ul class="gr-tree" role="tree">
 *     <li role="treeitem" aria-level="1" aria-expanded="true" tabindex="-1">
 *       <div class="gr-tree-node">
 *         <button class="gr-tree-node__toggle">…</button> … <span class="gr-tree-node__name">…</span>
 *       </div>
 *       <ul role="group">…</ul>
 *     </li>
 *   </ul>
 *
 * A row with `aria-expanded` has a branch to open and close. The tree follows
 * the WAI-ARIA tree pattern: one row is tabbable at a time, and the arrow keys
 * move, expand and collapse.
 *
 * A tree the server rendered whole is marked `data-gr-tree` and needs no script
 * of its own: it is attached here, filtered in the page by the box that names
 * it (`data-gr-tree-filter`), and opened at the row marked
 * `data-gr-tree-target`. A page that builds its rows itself calls
 * `grTree.attach(tree, options)` and keeps what is its own (what a click on a
 * row does, how a branch is loaded) in its own script.
 */
document.addEventListener('DOMContentLoaded', function () {
    const ROW = 'li[role="treeitem"]';

    /**
     * Give `tree` its behaviour. Options, all optional:
     *
     * - `load(li, branch)`: called before a branch opens, for a page that
     *   fetches a row's children; may be async, and answering `false` leaves
     *   the branch closed. A branch opened again while it is loading waits for
     *   that same load, so two clicks never fill it twice.
     * - `onActivate(li, how)`: a click on a row (`'click'`), or Enter
     *   (`'enter'`) or Space (`'space'`) on the focused one. Without it, Enter
     *   follows the row's name when the name is a link, and anything else
     *   opens or closes the row.
     */
    function attach(tree, options) {
        const settings = options || {};
        const loading = new WeakMap();
        const empty = tree.id ? document.querySelector('[data-gr-tree-empty="' + tree.id + '"]') : null;

        function rowOf(li) {
            return li.querySelector(':scope > .gr-tree-node');
        }

        function branchOf(li) {
            return li.querySelector(':scope > ul[role="group"]');
        }

        function parentOf(li) {
            return li.parentElement.closest(ROW);
        }

        function isOpen(li) {
            return li.getAttribute('aria-expanded') === 'true';
        }

        function show(li, open) {
            const branch = branchOf(li);
            if (!branch) {
                return;
            }
            branch.hidden = !open;
            li.setAttribute('aria-expanded', String(open));
        }

        // One load of a branch at a time: whoever asks meanwhile gets the same answer.
        function load(li, branch) {
            if (!loading.has(li)) {
                loading.set(li, Promise.resolve(settings.load(li, branch)).finally(function () {
                    loading.delete(li);
                }));
            }
            return loading.get(li);
        }

        async function setExpanded(li, open) {
            const branch = branchOf(li);
            if (!branch) {
                return;
            }
            if (open && settings.load && (await load(li, branch)) === false) {
                return;
            }
            show(li, open);
        }

        function expand(li) {
            return setExpanded(li, true);
        }

        function collapse(li) {
            return setExpanded(li, false);
        }

        function toggle(li) {
            return setExpanded(li, !isOpen(li));
        }

        function activate(li, how) {
            if (settings.onActivate) {
                settings.onActivate(li, how);
                return;
            }
            const link = how === 'enter' ? rowOf(li).querySelector('a.gr-tree-node__name') : null;
            if (link) {
                link.click();
            } else {
                toggle(li);
            }
        }

        // Rows a person can see now, in order: none inside a closed branch, none the filter hid.
        function visibleRows() {
            return Array.from(tree.querySelectorAll(ROW)).filter(function (li) {
                return !li.closest('[hidden]');
            });
        }

        function setTabStop(li) {
            tree.querySelectorAll(ROW).forEach(function (other) {
                other.tabIndex = other === li ? 0 : -1;
            });
        }

        // One row is in the tab order: the selected one, else the first.
        function resetTabStop() {
            const first = tree.querySelector('li[aria-selected="true"]') || visibleRows()[0];
            if (first) {
                setTabStop(first);
            }
        }

        function focusRow(li) {
            if (!li) {
                return;
            }
            setTabStop(li);
            li.focus();
            rowOf(li).scrollIntoView({block: 'nearest'});
        }

        // Open every branch above `li`, top first, and bring its row into view.
        async function reveal(li) {
            const above = [];
            for (let parent = parentOf(li); parent; parent = parentOf(parent)) {
                above.unshift(parent);
            }
            for (const parent of above) {
                await expand(parent);
            }
            setTabStop(li);
            rowOf(li).scrollIntoView({block: 'center'});
        }

        /**
         * Narrow a tree that is all in the page to the rows whose
         * `data-gr-tree-text` holds `text`. A match is shown with the rows
         * above it, opened down to it, and everything beneath a match is kept.
         * An empty `text` puts back every row and what was open before.
         */
        function filter(text) {
            const query = (text || '').trim().toLowerCase();
            const rows = Array.from(tree.querySelectorAll(ROW));
            const branches = rows.filter(function (li) {
                return li.hasAttribute('aria-expanded');
            });
            if (!query) {
                rows.forEach(function (li) {
                    li.hidden = false;
                });
                branches.forEach(function (li) {
                    if (li.dataset.grTreeWasOpen !== undefined) {
                        show(li, li.dataset.grTreeWasOpen === 'true');
                        delete li.dataset.grTreeWasOpen;
                    }
                });
                if (empty) {
                    empty.hidden = true;
                }
                resetTabStop();
                return;
            }
            branches.forEach(function (li) {
                if (li.dataset.grTreeWasOpen === undefined) {
                    li.dataset.grTreeWasOpen = String(isOpen(li));
                }
            });
            const matches = new Set(rows.filter(function (li) {
                return (li.dataset.grTreeText || '').indexOf(query) !== -1;
            }));
            // A row leads to a match when a row beneath it matches.
            const leads = new Set();
            matches.forEach(function (li) {
                for (let parent = parentOf(li); parent && !leads.has(parent); parent = parentOf(parent)) {
                    leads.add(parent);
                }
            });
            rows.forEach(function (li) {
                let kept = matches.has(li) || leads.has(li);
                for (let parent = parentOf(li); parent && !kept; parent = parentOf(parent)) {
                    kept = matches.has(parent);
                }
                li.hidden = !kept;
            });
            branches.forEach(function (li) {
                show(li, leads.has(li) || li.dataset.grTreeWasOpen === 'true');
            });
            if (empty) {
                empty.hidden = matches.size > 0;
            }
            resetTabStop();
        }

        tree.addEventListener('click', function (event) {
            const row = event.target.closest('.gr-tree-node');
            if (!row || !tree.contains(row)) {
                return;
            }
            const li = row.parentElement;
            if (event.target.closest('.gr-tree-node__toggle')) {
                li.focus();
                toggle(li);
                return;
            }
            // A link, a menu or a tick box in the row does what it does, and nothing more.
            if (event.target.closest('a, button, input, label, .gr-tree-node__actions')) {
                return;
            }
            li.focus();
            activate(li, 'click');
        });

        tree.addEventListener('keydown', async function (event) {
            const li = event.target.closest(ROW);
            if (!li || event.target !== li) {
                return;
            }
            const rows = visibleRows();
            const at = rows.indexOf(li);
            const open = isOpen(li);
            switch (event.key) {
            case 'ArrowDown':
                focusRow(rows[at + 1]);
                break;
            case 'ArrowUp':
                focusRow(rows[at - 1]);
                break;
            case 'Home':
                focusRow(rows[0]);
                break;
            case 'End':
                focusRow(rows[rows.length - 1]);
                break;
            case 'ArrowRight':
                if (branchOf(li) && !open) {
                    await expand(li);
                } else if (open) {
                    focusRow(branchOf(li).querySelector(':scope > ' + ROW + ':not([hidden])'));
                }
                break;
            case 'ArrowLeft':
                if (open) {
                    await collapse(li);
                } else {
                    focusRow(parentOf(li));
                }
                break;
            case 'Enter':
                activate(li, 'enter');
                break;
            case ' ':
                activate(li, 'space');
                break;
            default:
                return;
            }
            event.preventDefault();
        });

        tree.addEventListener('focusin', function (event) {
            const li = event.target.closest(ROW);
            if (li && event.target === li) {
                setTabStop(li);
            }
        });

        resetTabStop();

        return {
            expand: expand,
            collapse: collapse,
            toggle: toggle,
            reveal: reveal,
            filter: filter,
            focusRow: focusRow,
            resetTabStop: resetTabStop,
            rowOf: rowOf,
        };
    }

    // Call `callback` with the box's text once typing pauses.
    function onFilter(box, callback, delay) {
        let timer = null;
        box.addEventListener('input', function () {
            clearTimeout(timer);
            timer = setTimeout(function () {
                callback(box.value);
            }, delay === undefined ? 250 : delay);
        });
    }

    window.grTree = {attach: attach, onFilter: onFilter};

    // A tree the server rendered whole: nothing is stored, so it opens as it was rendered.
    document.querySelectorAll('[data-gr-tree]').forEach(function (tree) {
        const controller = attach(tree);
        const box = document.querySelector('[data-gr-tree-filter="' + tree.id + '"]');
        if (box) {
            onFilter(box, controller.filter, 100);
            if (box.value) {
                controller.filter(box.value);
            }
        }
        const target = tree.querySelector('li[data-gr-tree-target]');
        if (target) {
            controller.reveal(target);
        }
    });
});
