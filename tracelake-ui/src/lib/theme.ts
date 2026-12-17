export type Theme = "light" | "dark";

const storageKey = "evaris-theme";

export function getInitialTheme(): Theme {
  try {
    return localStorage.getItem(storageKey) === "light" ? "light" : "dark";
  } catch {
    return "dark";
  }
}

export function applyTheme(theme: Theme): void {
  document.documentElement.classList.toggle("dark", theme === "dark");
  try {
    localStorage.setItem(storageKey, theme);
  } catch {}
}
