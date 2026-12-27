(function () {
    'use strict';

    // -------------------------------------------------------------------------
    // Navbar burger toggle (mobile)
    // -------------------------------------------------------------------------
    const burger = document.getElementById('gr-navbar-burger');
    const menu = document.getElementById('gr-navbar-menu');

    if (burger && menu) {
        burger.addEventListener('click', () => {
            const isOpen = menu.classList.toggle('is-open');
            burger.classList.toggle('is-open', isOpen);
            burger.setAttribute('aria-expanded', String(isOpen));
        });
    }

    // -------------------------------------------------------------------------
    // Navbar dropdowns (Apps) — click and keyboard, not hover, so it works the
    // same on a phone, where it opens inline inside the burger menu.
    // -------------------------------------------------------------------------
    document.querySelectorAll('[data-gr-dropdown]').forEach((dropdown) => {
        const toggle = dropdown.querySelector('.gr-navbar-dropdown-toggle');
        const panel = dropdown.querySelector('.gr-navbar-dropdown-menu');
        if (!toggle || !panel) return;

        const items = () => Array.from(panel.querySelectorAll('a'));

        const setOpen = (open) => {
            panel.hidden = !open;
            dropdown.classList.toggle('is-open', open);
            toggle.setAttribute('aria-expanded', String(open));
        };

        toggle.addEventListener('click', (event) => {
            event.stopPropagation();
            setOpen(panel.hidden);
        });

        toggle.addEventListener('keydown', (event) => {
            if (event.key === 'ArrowDown') {
                event.preventDefault();
                setOpen(true);
                items()[0]?.focus();
            }
        });

        panel.addEventListener('keydown', (event) => {
            const links = items();
            const index = links.indexOf(document.activeElement);
            if (event.key === 'ArrowDown') {
                event.preventDefault();
                links[(index + 1) % links.length]?.focus();
            } else if (event.key === 'ArrowUp') {
                event.preventDefault();
                links[(index - 1 + links.length) % links.length]?.focus();
            }
        });

        dropdown.addEventListener('keydown', (event) => {
            if (event.key === 'Escape' && !panel.hidden) {
                setOpen(false);
                toggle.focus();
            }
        });

        dropdown.addEventListener('focusout', (event) => {
            if (!dropdown.contains(event.relatedTarget)) setOpen(false);
        });

        document.addEventListener('click', (event) => {
            if (!dropdown.contains(event.target)) setOpen(false);
        });
    });

    // -------------------------------------------------------------------------
    // Filter cards — fold and unfold on their header. A card with `data-narrow`
    // keeps a state of its own for a narrow page, where it is served
    // folded (#1110); georiva-home.css reads both.
    // -------------------------------------------------------------------------
    const narrowPage = window.matchMedia('(max-width: 768px)');
    document.querySelectorAll('[data-filter-toggle]').forEach((header) => {
        const card = document.getElementById(header.dataset.filterToggle);
        if (!card) return;

        const hasNarrowState = () => card.dataset.narrow && narrowPage.matches;

        function toggle() {
            if (hasNarrowState()) {
                card.dataset.narrow = card.dataset.narrow === 'open' ? 'closed' : 'open';
            } else {
                card.classList.toggle('is-open');
            }
        }

        function sayState() {
            const open = hasNarrowState() ? card.dataset.narrow === 'open' : card.classList.contains('is-open');
            header.setAttribute('aria-expanded', String(open));
        }

        header.setAttribute('role', 'button');
        header.setAttribute('tabindex', '0');
        header.addEventListener('click', toggle);
        header.addEventListener('keydown', (event) => {
            if (event.key !== 'Enter' && event.key !== ' ') return;
            event.preventDefault();
            toggle();
        });

        // Watched, as a page's own script may fold its card too.
        sayState();
        new MutationObserver(sayState).observe(card, {attributeFilter: ['class', 'data-narrow']});
        narrowPage.addEventListener('change', sayState);
    });

    // -------------------------------------------------------------------------
    // Dataset search — filter collection table rows by name
    // -------------------------------------------------------------------------
    const searchInput = document.getElementById('gr-dataset-search');
    const tableRows = document.querySelectorAll('.gr-collection-row');

    if (searchInput && tableRows.length) {
        searchInput.addEventListener('input', () => {
            const q = searchInput.value.toLowerCase().trim();
            tableRows.forEach(row => {
                const name = row.dataset.name || '';
                const catalog = row.dataset.catalog || '';
                const match = name.toLowerCase().includes(q) || catalog.toLowerCase().includes(q);
                row.style.display = match ? '' : 'none';
            });
        });
    }

    // -------------------------------------------------------------------------
    // Filter tags — filter collection table by time resolution
    // -------------------------------------------------------------------------
    const filterTags = document.querySelectorAll('.gr-filter-tag[data-filter]');

    if (filterTags.length && tableRows.length) {
        filterTags.forEach(tag => {
            tag.addEventListener('click', () => {
                const active = tag.classList.contains('is-active');

                // Clear all active tags
                filterTags.forEach(t => t.classList.remove('is-active'));

                if (!active) {
                    tag.classList.add('is-active');
                    const filterVal = tag.dataset.filter;
                    tableRows.forEach(row => {
                        const match = !filterVal || row.dataset.resolution === filterVal;
                        row.style.display = match ? '' : 'none';
                    });
                } else {
                    // Toggle off — show all
                    tableRows.forEach(row => row.style.display = '');
                }
            });
        });
    }

})();
