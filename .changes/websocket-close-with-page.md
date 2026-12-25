---
"websocket": patch:bug
---

A page's connections now end when another page replaces it in its webview, also those still connecting. A page that was reloaded, or killed by the system and loaded again, left its connections open for the life of the app: each kept answering pings and kept delivering its messages to a page that no longer existed. A connection whose read failed is now let go too.
