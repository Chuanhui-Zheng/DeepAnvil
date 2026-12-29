/* DeepAnvil homepage interactions: nav, copy buttons, reveal, hero terminal loop. */
(function () {
  "use strict";

  // Mobile navigation
  var toggle = document.getElementById("navToggle");
  var links = document.getElementById("navLinks");
  if (toggle && links) {
    toggle.addEventListener("click", function () {
      var open = links.classList.toggle("open");
      toggle.setAttribute("aria-expanded", open ? "true" : "false");
    });
    links.addEventListener("click", function (e) {
      if (e.target && e.target.tagName === "A") {
        links.classList.remove("open");
        toggle.setAttribute("aria-expanded", "false");
      }
    });
  }

  // Copy buttons (target element or literal text)
  function flash(btn, text) {
    var old = btn.textContent;
    btn.textContent = text;
    setTimeout(function () { btn.textContent = old; }, 1400);
  }
  document.querySelectorAll("[data-copy-target]").forEach(function (btn) {
    btn.addEventListener("click", function () {
      var el = document.getElementById(btn.getAttribute("data-copy-target"));
      if (!el) return;
      navigator.clipboard.writeText(el.innerText).then(function () { flash(btn, "Copied"); }, function () { flash(btn, "Copy failed"); });
    });
  });
  document.querySelectorAll("[data-copy-text]").forEach(function (btn) {
    btn.addEventListener("click", function () {
      navigator.clipboard.writeText(btn.getAttribute("data-copy-text")).then(function () { flash(btn, "Copied"); }, function () { flash(btn, "Copy failed"); });
    });
  });

  // Install method tabs
  document.querySelectorAll("[data-install-tab]").forEach(function (tab) {
    tab.addEventListener("click", function () {
      var target = tab.getAttribute("data-install-tab");
      document.querySelectorAll("[data-install-tab]").forEach(function (other) {
        var active = other === tab;
        other.classList.toggle("active", active);
        other.setAttribute("aria-selected", active ? "true" : "false");
      });
      document.querySelectorAll("[data-install-panel]").forEach(function (panel) {
        panel.classList.toggle("active", panel.getAttribute("data-install-panel") === target);
      });
    });
  });

  // Scroll reveal
  var revealEls = document.querySelectorAll(".reveal");
  if ("IntersectionObserver" in window && !window.matchMedia("(prefers-reduced-motion: reduce)").matches) {
    var io = new IntersectionObserver(function (entries) {
      entries.forEach(function (entry) {
        if (entry.isIntersecting) {
          entry.target.classList.add("in");
          io.unobserve(entry.target);
        }
      });
    }, { threshold: 0.08, rootMargin: "0px 0px -40px 0px" });
    revealEls.forEach(function (el) { io.observe(el); });
  } else {
    revealEls.forEach(function (el) { el.classList.add("in"); });
  }

  // Hero terminal loop: reproduces the first-run flow in text form.
  var term = document.getElementById("heroTerm");
  if (!term) return;
  if (window.matchMedia("(prefers-reduced-motion: reduce)").matches) return;

  var sleep = function (ms) { return new Promise(function (r) { setTimeout(r, ms); }); };
  var esc = function (s) { return s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;"); };

  function makeLine(html, cls) {
    var d = document.createElement("div");
    if (cls) d.className = cls;
    d.innerHTML = html;
    term.appendChild(d);
    return d;
  }

  async function typeInto(node, text, delay) {
    for (var i = 0; i < text.length; i++) {
      node.textContent += text[i];
      await sleep(delay);
    }
  }

  async function run() {
    while (true) {
      term.innerHTML = "";

      // 1. `$ deepanvil`
      var cmdLine = makeLine('<span class="t-prompt">$</span> <span class="t-cmd"></span><span class="caret"></span>');
      var cmdSpan = cmdLine.querySelector(".t-cmd");
      await typeInto(cmdSpan, "deepanvil", 95);
      await sleep(520);
      var c = cmdLine.querySelector(".caret");
      if (c) c.remove();

      // 2. Welcome / trust dialog
      await sleep(260);
      var trust = makeLine(
        '<div class="t-box"><span class="t-ember">Welcome</span>\n' +
        '<span class="t-muted">Workspace:</span> ~/src/app   <span class="t-muted">Folder trust:</span> <span class="t-green">untrusted</span>\n' +
        '<span class="t-sel">▸ Trust workspace</span>    Continue untrusted    Exit\n' +
        '<span class="t-muted">Generated tools remain sandboxed and may request explicit access.</span></div>'
      );
      await sleep(1500);
      var sel = trust.querySelector(".t-sel");
      if (sel) { sel.style.background = "rgba(255,140,66,.3)"; sel.style.borderColor = "#ff8c42"; }
      await sleep(180);

      // 3. Setup: API key + API URL
      var setup = makeLine(
        '<div class="t-box"><span class="t-ember">Setup</span> · Step 1: API Key & URL\n' +
        'DeepAnvil needs an API key and API URL for your configured provider.\n' +
        '<span class="t-teal">API key → ~/.deepanvil/auth.json · API URL → ~/.deepanvil/config.toml</span>\n' +
        'API Key  <span class="t-ember" data-key></span><span class="caret" data-keycaret></span>\n' +
        'API URL  <span class="t-teal">https://api.deepseek.com</span>\n' +
        '<span class="t-muted">Tab field · Ctrl+R fetch models · Enter save & continue · Esc exit</span></div>'
      );
      var keySpan = setup.querySelector("[data-key]");
      await sleep(500);
      for (var i = 0; i < 32; i++) {
        keySpan.textContent += "*";
        await sleep(i < 5 ? 55 : 28);
      }
      await sleep(650);
      var kc = setup.querySelector("[data-keycaret]");
      if (kc) kc.remove();

      // 4. Fetched models
      makeLine(
        '<div class="t-box"><span class="t-ember">Setup</span> · Step 2: Select Models\n' +
        '  › <span class="t-teal">[x] deepseek-chat</span>\n' +
        '    [ ] deepseek-reasoner\n' +
        '<span class="t-muted">↑↓ move · Space toggle · A all · R refresh · Enter save · Esc exit</span></div>'
      );
      await sleep(1500);

      // 5. Saved
      makeLine(
        '<div class="t-box green"><span class="t-green">✓ API key and API URL saved successfully!</span>\n' +
        '<span class="t-muted">Saved to:</span> ~/.deepanvil/auth.json  ·  API URL: https://api.deepseek.com</div>'
      );
      await sleep(1700);

      // 5. Main prompt
      var promptLine = makeLine('<span class="t-prompt">›</span> <span></span><span class="caret"></span>');
      var spans = promptLine.querySelectorAll("span");
      await typeInto(spans[1], "fix the failing auth test", 48);
      await sleep(2600);

      // brief fade before loop
      term.style.transition = "opacity .35s ease";
      term.style.opacity = "0";
      await sleep(380);
      term.style.opacity = "1";
      await sleep(300);
    }
  }
  run();
})();
