# Minecraftius website

Static multi-page website for Minecraftius, published under `/minecraftius/` on GitHub Pages.

## Pages

- `/` — home
- `/about/` — origin story and creator
- `/radio/` — browser audio receiver (requires a direct stream URL)
- `/vehicles/` — transport
- `/technology/` — systems and experiments

Each route is a directory containing `index.html`, so URLs do not expose `.html` filenames.

## Compatibility

The site uses plain HTML, CSS, and vanilla JavaScript. No build step, framework, module loader, or server-side code is required. This keeps it lightweight for Chromium-based in-game browsers such as WebDisplays. All site navigation uses absolute paths rooted at `/minecraftius/`.

The radio page does not claim a live Minecraftius broadcast exists. Add a direct HTTP(S) audio stream URL in the receiver to play a stream; browser autoplay and mixed-content restrictions may apply.
