// Starts the API reference. The token lives only in this page's memory: it is
// never stored, and it goes only to this server.
"use strict";
(function () {
  var doc = document.getElementById("doc");
  var msg = document.getElementById("msg");
  var input = document.getElementById("token");
  var token = "";

  function fail(text) { msg.textContent = text; }

  function load() {
    token = input.value.trim();
    msg.textContent = "";
    if (!token) { fail("Enter a token first."); return; }
    fetch("/v1/openapi.json", { headers: { Authorization: "Bearer " + token } })
      .then(function (response) {
        if (!response.ok) { throw new Error("The server answered " + response.status + ". Check the token."); }
        return response.json();
      })
      .then(function (spec) {
        return customElements.whenDefined("rapi-doc").then(function () { return spec; });
      })
      .then(function (spec) {
        doc.style.display = "block";
        doc.setAttribute("server-url", window.location.origin);
        return doc.loadSpec(spec);
      })
      .then(function () {
        doc.setApiKey("bearer", token);
      })
      .catch(function (error) { fail(error.message); });
  }

  // Sent with every "Try" request. A change to data asks first.
  doc.addEventListener("before-try", function (event) {
    var detail = event.detail || {};
    var request = detail.request;
    if (!request) { return; }
    request.headers.set("Authorization", "Bearer " + token);
    var method = (request.method || "GET").toUpperCase();
    if (method !== "GET" && method !== "HEAD" && !window.confirm(method + " " + request.url + "\n\nThis changes data on this server. Send it?")) {
      detail.controller.abort();
    }
  });

  document.getElementById("load").addEventListener("click", load);
  input.addEventListener("keydown", function (e) { if (e.key === "Enter") { load(); } });
})();
