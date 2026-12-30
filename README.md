# CMTD-BOT

## Server setup

1. Open `/panel → Voice + LFG`. Choose a join-to-create lobby and one or two recruitment channels.
2. In `/panel → Tools`, select the features to keep enabled. **Defaults** sets the host grace period, squad size, alert limit, room themes and game modes. The W/F/L reaction filter is also here.
3. Use **Publish hub in…** to pick a text channel. Selecting the same channel refreshes the existing card. **Remove hub** removes the card. Members see their results privately.

## Rooms and squads

Join the lobby and open `/vc`. **More** contains room sizes, visibility, themes and settings. Save up to three presets in **Settings**. Use **Members** for current participants and **Invite** for someone outside the room.

**Find squad** posts the selected mode, modifiers, open seats and optional requirements. Hidden rooms are excluded. Locked rooms accept join requests for two minutes. Closing or hiding a room removes its listings.

After the grace period the bot transfers ownership to an available co-host. Guest handoff is opt-in. Empty rooms are removed after the grace period. Connected players are never removed just for being silent.

## Trading

- `/value` offers price history, a prefilled private calculator and base price alerts via DM. History uses recorded price changes.
- `/watchlist` lists subscriptions and lets a member unsubscribe. Alerts are checked every two minutes.
- `/compare` compares two units. Ranges use their midpoint.
- `/inventory` stores a personal collection per server. Set an absolute quantity, or zero to remove a unit. Unpriced units are listed separately from the total.

## Metrics

Only the configured bot owner sees the private section of `/stats`. Counts exclude the owner. Activity is grouped by UTC day with pseudonymous visitor keys and a 30-day window. Inventory and alert subscriptions use Discord IDs to deliver those features. No voice audio or chat content is collected for metrics.

First visits are relative to that window. LFG attribution counts a member who joins the selected room within five minutes of a listing interaction. Room averages include completed rooms recorded since tracking began. Disable collection under **Tools → Usage statistics**.

## Offline checks

Install the pinned dependencies and run `python test_bot.py` from the repository root. Tests use a temporary SQLite database and mocked Discord interactions.
