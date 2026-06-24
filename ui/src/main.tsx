/**
 * Application entry point — mounts the React tree into the DOM root.
 *
 * Imports the global theme CSS and renders the App shell. The FOUC prevention
 * script in index.html has already applied the theme attribute before this
 * module loads.
 */

import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { App } from "./App";
import "./styles/theme.css";

const rootElement = document.getElementById("root");

if (!rootElement) {
  throw new Error("Root element not found");
}

createRoot(rootElement).render(
  <StrictMode>
    <App />
  </StrictMode>,
);
