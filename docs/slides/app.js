(() => {
  'use strict';
  const $ = id => document.getElementById(id);
  const slides = Array.from(document.querySelectorAll('.slide'));
  const previous = $('previous'), next = $('next'), counter = $('counter'), status = $('status');
  const notesDialog = $('notesDialog'), videoDialog = $('videoDialog'), helpDialog = $('helpDialog');
  const videoButton = $('videoButton'), player = $('player'), input = $('clipInput');
  const deckTitle = document.title;
  const clips = new Map();
  let current = 0, step = 0, activeClip = null;

  const pad = n => String(n).padStart(2, '0');
  slides.forEach((slide, i) => { const page = slide.querySelector('.page'); if (page) page.textContent = `${pad(i + 1)} / ${pad(slides.length)}`; });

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
      s.querySelectorAll('[data-step]').forEach(el => el.classList.toggle('shown', i === current && Number(el.dataset.step) <= shownUpTo));
    });
    const remaining = steps.length - step;
    previous.disabled = current === 0 && step === 0;
    next.disabled = current === slides.length - 1 && remaining === 0;
    counter.textContent = `${current + 1} / ${slides.length}`;
    status.textContent = remaining ? `${remaining} more on this slide` : '';
    const clip = slide.dataset.clip;
    videoButton.hidden = !clip; videoButton.textContent = clip ? `Video ${clip}` : 'Video';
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
  function notes() {
    const source = slides[current].querySelector('.notes-source');
    $('notesTitle').textContent = `Slide ${current + 1} · Speaker notes`;
    $('notesContent').textContent = source ? source.textContent.trim() : 'No notes for this slide.';
    notesDialog.showModal();
  }
  async function fullscreen() {
    try { if (document.fullscreenElement) await document.exitFullscreen(); else if (document.documentElement.requestFullscreen) await document.documentElement.requestFullscreen(); else status.textContent = 'Use your browser’s fullscreen command.'; }
    catch { status.textContent = 'Use your browser’s fullscreen command.'; }
  }
  // A slide opts into a clip with data-clip="A" and an optional data-clip-title.
  function showVideo() {
    const slide = slides[current], name = slide.dataset.clip; if (!name) return;
    activeClip = name;
    $('videoHint').textContent = 'Choose your recorded clip. This deck does not include a recording.';
    $('videoTitle').textContent = slide.dataset.clipTitle || `Clip ${name}`;
    const clip = clips.get(name);
    player.pause();
    if (clip) { player.src = clip.url; player.hidden = false; $('videoHint').hidden = true; $('clipName').textContent = clip.name; }
    else { player.removeAttribute('src'); player.load(); player.hidden = true; $('videoHint').hidden = false; $('clipName').textContent = 'Your file stays on this computer.'; }
    videoDialog.showModal();
  }
  input.addEventListener('change', () => {
    const file = input.files[0]; if (!file || !activeClip) return;
    const old = clips.get(activeClip); if (old) URL.revokeObjectURL(old.url);
    const url = URL.createObjectURL(file); clips.set(activeClip, {url, name:file.name});
    player.src = url; player.hidden = false; player.load(); $('videoHint').hidden = true; $('clipName').textContent = file.name; input.value = '';
  });
  player.addEventListener('error', () => { $('videoHint').hidden = false; $('videoHint').textContent = 'This browser could not play the clip. Try an MP4 with H.264 video.'; });
  previous.addEventListener('click', back); next.addEventListener('click', forward);
  $('notesButton').addEventListener('click', notes);
  $('fullButton').addEventListener('click', fullscreen);
  $('printButton').addEventListener('click', () => window.print());
  $('helpButton').addEventListener('click', () => helpDialog.showModal());
  $('chooseClip').addEventListener('click', () => input.click());
  videoButton.addEventListener('click', showVideo);
  document.querySelectorAll('[data-close]').forEach(button => button.addEventListener('click', () => button.closest('dialog').close()));
  videoDialog.addEventListener('close', () => player.pause());
  document.addEventListener('keydown', event => {
    if (event.ctrlKey || event.metaKey || event.altKey || event.target.closest('input,textarea,select,video')) return;
    if (document.querySelector('dialog[open]')) return;
    if (event.target.closest('button,a') && [' ', 'Enter'].includes(event.key)) return;
    const actions = { ArrowRight:forward, PageDown:forward, ' ':forward, ArrowLeft:back, PageUp:back, Home:() => go(0), End:() => go(slides.length - 1, true), n:notes, f:fullscreen, p:() => window.print(), v:showVideo, '?':() => helpDialog.showModal() };
    const action = actions[event.key] || actions[event.key.toLowerCase()]; if (action) { event.preventDefault(); action(); }
  });
  window.addEventListener('beforeprint', () => document.querySelectorAll('[data-step]').forEach(el => el.classList.add('shown')));
  window.addEventListener('afterprint', () => render(false));
  window.addEventListener('resize', fit); window.addEventListener('hashchange', fromHash);
  window.addEventListener('beforeunload', () => { for (const clip of clips.values()) URL.revokeObjectURL(clip.url); });
  fromHash(); fit();
})();
