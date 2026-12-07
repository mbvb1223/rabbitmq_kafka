(() => {
  'use strict';
  const $ = id => document.getElementById(id);
  const slides = Array.from(document.querySelectorAll('.slide'));
  const previous = $('previous'), next = $('next'), pageInput = $('pageInput'), status = $('status');
  const deckTitle = document.title;
  let current = 0, step = 0;

  const pad = n => String(n).padStart(2, '0');
  slides.forEach((slide, i) => { const page = slide.querySelector('.page'); if (page) page.textContent = `${pad(i + 1)} / ${pad(slides.length)}`; });
  $('pageTotal').textContent = slides.length;

  // Elements sharing a data-step number appear on the same click.
  const stepsOf = slide => [...new Set(Array.from(slide.querySelectorAll('[data-step]'), el => Number(el.dataset.step)))].sort((a, b) => a - b);

  function fit() {
    const viewport = $('viewport');
    $('deck').style.setProperty('--scale', Math.min(viewport.clientWidth / 1280, viewport.clientHeight / 720));
  }
  function render(updateHash = true) {
    const slide = slides[current], steps = stepsOf(slide), shownUpTo = step ? steps[step - 1] : -Infinity;
    slides.forEach((s, i) => {
      s.classList.toggle('active', i === current); s.setAttribute('aria-hidden', String(i !== current)); s.inert = i !== current;
      s.querySelectorAll('[data-step]').forEach(el => {
        const n = Number(el.dataset.step);
        el.classList.toggle('shown', i === current && n <= shownUpTo);
        el.classList.toggle('current', i === current && n === shownUpTo);
      });
    });
    const remaining = steps.length - step;
    previous.disabled = current === 0 && step === 0;
    next.disabled = current === slides.length - 1 && remaining === 0;
    pageInput.value = current + 1;
    status.textContent = remaining ? `${remaining} more on this slide` : '';
    document.title = `${current + 1}/${slides.length} · ${deckTitle}`;
    if (updateHash) history.replaceState(null, '', `#slide-${current + 1}`);
  }
  function go(index, atEnd = false) {
    current = Math.max(0, Math.min(slides.length - 1, index));
    step = atEnd ? stepsOf(slides[current]).length : 0;
    render();
  }
  function forward() { if (step < stepsOf(slides[current]).length) { step++; render(false); } else if (current < slides.length - 1) go(current + 1); }
  function back() { if (step > 0) { step--; render(false); } else if (current > 0) go(current - 1, true); }
  function fromHash() {
    const match = /^#slide-(\d+)$/.exec(location.hash);
    current = Math.max(0, Math.min(slides.length - 1, match ? Number(match[1]) - 1 : 0)); step = 0;
    render(false);
  }
  pageInput.addEventListener('keydown', event => {
    if (event.key === 'Enter') { const page = parseInt(pageInput.value, 10); if (page) go(page - 1); pageInput.blur(); }
    else if (event.key === 'Escape') pageInput.blur();
  });
  pageInput.addEventListener('focus', () => pageInput.select());
  // Abandoned or invalid input snaps back to the slide actually shown.
  pageInput.addEventListener('blur', () => { pageInput.value = current + 1; });
  previous.addEventListener('click', back); next.addEventListener('click', forward);
  document.addEventListener('keydown', event => {
    if (event.ctrlKey || event.metaKey || event.altKey || event.target.closest('input,textarea,select')) return;
    if (event.target.closest('button,a') && [' ', 'Enter'].includes(event.key)) return;
    const actions = { ArrowRight:forward, PageDown:forward, ' ':forward, ArrowLeft:back, PageUp:back, Home:() => go(0), End:() => go(slides.length - 1, true), g:() => pageInput.focus() };
    const action = actions[event.key] || actions[event.key.toLowerCase()]; if (action) { event.preventDefault(); action(); }
  });
  window.addEventListener('beforeprint', () => document.querySelectorAll('[data-step]').forEach(el => { el.classList.add('shown'); el.classList.remove('current'); }));
  window.addEventListener('afterprint', () => render(false));
  window.addEventListener('resize', fit); window.addEventListener('hashchange', fromHash);
  fromHash(); fit();
})();
