/* Minecraftius — lightweight browser behaviour; no libraries required. */
(function () {
  var button = document.getElementById('connect-stream');
  if (!button) return;
  var input = document.getElementById('stream-url');
  var audio = document.getElementById('radio-audio');
  var status = document.getElementById('radio-status');
  button.addEventListener('click', function () {
    var url = input.value.trim();
    if (!url) { status.textContent = 'ADD A DIRECT AUDIO STREAM URL FIRST'; input.focus(); return; }
    try {
      var parsed = new URL(url);
      if (parsed.protocol !== 'https:' && parsed.protocol !== 'http:') throw new Error('Unsupported protocol');
      audio.src = parsed.href;
      audio.load();
      var promise = audio.play();
      if (promise && promise.catch) promise.catch(function () {
        status.textContent = 'STREAM LOADED — PRESS PLAY OR CHECK THE STREAM URL';
      });
      status.textContent = 'STREAM LOADED — CONNECTING…';
    } catch (error) {
      status.textContent = 'INVALID URL — USE A DIRECT HTTP OR HTTPS AUDIO STREAM';
    }
  });
  audio.addEventListener('playing', function () { status.textContent = 'RECEIVING AUDIO — YOU ARE TUNED IN'; });
  audio.addEventListener('error', function () { status.textContent = 'COULD NOT PLAY THIS STREAM — CHECK THE URL AND FORMAT'; });
})();