(() => {
  'use strict';
  const slides = Array.from(document.querySelectorAll('.slide'));
  const previous = document.getElementById('previous'), next = document.getElementById('next');
  const counter = document.getElementById('counter'), status = document.getElementById('status');
  const notesDialog = document.getElementById('notesDialog'), videoDialog = document.getElementById('videoDialog'), helpDialog = document.getElementById('helpDialog');
  const videoButton = document.getElementById('videoButton'), player = document.getElementById('player'), input = document.getElementById('clipInput');
  const clips = new Map();
  let current = 0, activeClip = 'A';
  const clipForSlide = () => current === 2 ? 'A' : (current === 3 || current === 4 ? 'B' : null);
  function fit() {
    const viewport = document.getElementById('viewport');
    document.getElementById('deck').style.setProperty('--scale', Math.min(viewport.clientWidth / 1280, viewport.clientHeight / 720));
  }
  function go(index, updateHash = true) {
    current = Math.max(0, Math.min(slides.length - 1, index));
    slides.forEach((slide, i) => { slide.classList.toggle('active', i === current); slide.setAttribute('aria-hidden', String(i !== current)); slide.inert = i !== current; });
    previous.disabled = current === 0; next.disabled = current === slides.length - 1;
    counter.textContent = `${current + 1} / ${slides.length}`;
    videoButton.hidden = clipForSlide() === null;
    videoButton.textContent = clipForSlide() ? `Video ${clipForSlide()}` : 'Video';
    status.textContent = current === 2 ? 'Pause for a prediction before video A' : current === 3 ? 'Ask what to change before video B' : '';
    document.title = `${current + 1}/${slides.length} · Learning with AI`;
    if (updateHash) history.replaceState(null, '', `#slide-${current + 1}`);
  }
  function fromHash() { const match = /^#slide-(\d+)$/.exec(location.hash); go(match ? Number(match[1]) - 1 : 0, false); }
  function notes() { document.getElementById('notesTitle').textContent = `Slide ${current + 1} · Speaker notes`; document.getElementById('notesContent').textContent = slides[current].querySelector('.notes-source').textContent.trim(); notesDialog.showModal(); }
  async function fullscreen() {
    try { if (document.fullscreenElement) await document.exitFullscreen(); else if (document.documentElement.requestFullscreen) await document.documentElement.requestFullscreen(); else status.textContent = 'Use your browser’s fullscreen command.'; }
    catch { status.textContent = 'Use your browser’s fullscreen command.'; }
  }
  function showVideo() {
    const name = clipForSlide(); if (!name) return;
    activeClip = name;
    document.getElementById('videoHint').textContent = 'Choose your recorded clip. This deck does not include a recording.';
    document.getElementById('videoTitle').textContent = name === 'A' ? 'Clip A: twenty workers, four partitions' : 'Clip B: increase the partition count';
    const clip = clips.get(name);
    player.pause();
    if (clip) { player.src = clip.url; player.hidden = false; document.getElementById('videoHint').hidden = true; document.getElementById('clipName').textContent = clip.name; }
    else { player.removeAttribute('src'); player.load(); player.hidden = true; document.getElementById('videoHint').hidden = false; document.getElementById('clipName').textContent = 'Your file stays on this computer.'; }
    videoDialog.showModal();
  }
  input.addEventListener('change', () => {
    const file = input.files[0]; if (!file) return;
    const old = clips.get(activeClip); if (old) URL.revokeObjectURL(old.url);
    const url = URL.createObjectURL(file); clips.set(activeClip, {url, name:file.name});
    player.src = url; player.hidden = false; player.load(); document.getElementById('videoHint').hidden = true; document.getElementById('clipName').textContent = file.name; input.value = '';
  });
  player.addEventListener('error', () => { document.getElementById('videoHint').hidden = false; document.getElementById('videoHint').textContent = 'This browser could not play the clip. Try an MP4 with H.264 video.'; });
  previous.addEventListener('click', () => go(current - 1)); next.addEventListener('click', () => go(current + 1));
  document.getElementById('notesButton').addEventListener('click', notes);
  document.getElementById('fullButton').addEventListener('click', fullscreen);
  document.getElementById('printButton').addEventListener('click', () => window.print());
  document.getElementById('helpButton').addEventListener('click', () => helpDialog.showModal());
  document.getElementById('chooseClip').addEventListener('click', () => input.click());
  videoButton.addEventListener('click', showVideo);
  document.querySelectorAll('[data-close]').forEach(button => button.addEventListener('click', () => button.closest('dialog').close()));
  videoDialog.addEventListener('close', () => player.pause());
  document.addEventListener('keydown', event => {
    if (event.ctrlKey || event.metaKey || event.altKey || event.target.closest('input,textarea,select,video')) return;
    if (document.querySelector('dialog[open]')) return;
    if (event.target.closest('button,a') && [' ', 'Enter'].includes(event.key)) return;
    const actions = { ArrowRight:() => go(current+1), PageDown:() => go(current+1), ' ':() => go(current+1), ArrowLeft:() => go(current-1), PageUp:() => go(current-1), Home:() => go(0), End:() => go(slides.length-1), n:notes, f:fullscreen, p:() => window.print(), v:showVideo, '?':() => helpDialog.showModal() };
    const action = actions[event.key] || actions[event.key.toLowerCase()]; if (action) { event.preventDefault(); action(); }
  });
  window.addEventListener('resize', fit); window.addEventListener('hashchange', fromHash);
  window.addEventListener('beforeunload', () => { for (const clip of clips.values()) URL.revokeObjectURL(clip.url); });
  fromHash(); fit();
})();
