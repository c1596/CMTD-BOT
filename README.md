# CMTD-BOT

## Server setup

1. Open `/panel → Voice + LFG`. Choose a join-to-create lobby and one or two recruitment channels.
2. In `/panel → Tools`, select the features to keep enabled. **Defaults** sets the host grace period, squad size, alert limit, room themes and game modes. The W/F/L reaction filter is also here.
3. Use **Publish hub in…** to pick a text channel. Selecting the same channel refreshes the existing card. **Remove hub** removes the card. Members see their results privately.

## Rooms and squads

Open `/panel → Tools → Activity` to configure the lobby guide, invitation controls, rewards, price shortcuts and additional metrics. **Edit defaults** saves the lobby name, guide text, minutes per level, daily cap and three unlock levels. **Rename lobby** applies the name to the configured join-to-create channel. Choose a text channel above it for the guide. Publishing again in that channel updates the same message.

**Invite** offers a server link that respects room permissions, access for one member, or access with a DM. Only the owner can make a room visible and open in one step. Blocks and bans remain in force.

Use `/voice_level` or **More → My level** for private progress and room colours. The default is one level every 30 eligible minutes with a two-hour daily cap. Time is sampled every 30 seconds in custom rooms with at least two non-bot listeners. Deafened members and the AFK channel are excluded. No audio is processed. Progress and colour are stored per member and server separately from usage metrics.

In **Reward roles**, select optional cosmetic roles, then enable **Cosmetic roles**. The bot needs Manage Roles and can only grant lower roles with no server permissions or channel grants. Clearing a role stops future awards. Existing awards remain.

Join the lobby and open `/vc`. **More** contains room sizes, visibility, themes and settings. Save up to three presets in **Settings**. Use **Members** for current participants and **Invite** for someone outside the room.

**Find squad** posts the selected mode, modifiers, open seats and optional requirements. Hidden rooms are excluded. Locked rooms accept join requests for two minutes. Closing or hiding a room removes its listings.

After the grace period the bot transfers ownership to an available co-host. Guest handoff is opt-in. Empty rooms are removed after the grace period. Connected players are never removed just for being silent.

## Trading

New bot value posts include **Check value** and **Calculator**. Enable **Reply to team value updates** to also post the buttons below new recognized staff reports in the configured channel. Edits and history imports do not send replies.

- `/value` offers price history, a prefilled private calculator and base price alerts via DM. History uses recorded price changes.
- `/watchlist` lists subscriptions and lets a member unsubscribe. Alerts are checked every two minutes.
- `/compare` compares two units. Ranges use their midpoint.
- `/inventory` stores a personal collection per server. Set an absolute quantity, or zero to remove a unit. Unpriced units are listed separately from the total.

## Metrics

The private hourly chart compares completed UTC hours today and yesterday. Time to first guest is averaged over completed rooms with a recorded guest arrival. Both measurements start when installed.

Only the configured bot owner sees the private section of `/stats`. Counts exclude the owner. Activity is grouped by UTC day with pseudonymous visitor keys and a 30-day window. Inventory and alert subscriptions use Discord IDs to deliver those features. No voice audio or chat content is collected for metrics.

First visits are relative to that window. LFG attribution counts a member who joins the selected room within five minutes of a listing interaction. Room averages include completed rooms recorded since tracking began. Disable collection under **Tools → Usage statistics**.

## Offline checks

Install the pinned dependencies and run `python test_bot.py` from the repository root. Tests use a temporary SQLite database and mocked Discord interactions.
