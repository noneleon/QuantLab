(function () {
  try {
    var saved = window.localStorage.getItem("quantlab-theme");
    var mode =
      saved === "light" || saved === "dark"
        ? saved
        : window.matchMedia && window.matchMedia("(prefers-color-scheme: light)").matches
          ? "light"
          : "dark";
    document.documentElement.setAttribute("data-theme", mode);
  } catch (e) {}
})();
