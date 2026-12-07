import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import App from "./App";

window.addEventListener("error", (event) => console.error("dashboard_error", { message: event.message }));
createRoot(document.getElementById("root")!).render(<StrictMode><App /></StrictMode>);
