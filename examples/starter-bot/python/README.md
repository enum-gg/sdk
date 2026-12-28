# Discord status bot

One message in a channel with a live card for each of your game servers: map,
players, a chart and a Join button. Plus a line when a server goes down or comes back. Yours to change. One bot covers all the servers in your project.

Don't want to write code? [Enum Bot](https://enum.gg/bot) does this with one command.
This is for when you want to change how it looks or what it does.

You need [Python](https://www.python.org/downloads/) 3.11 or newer.

1. **Make an Enum key.** Open [your developer console](https://enum.gg/console/developers),
   create a project, add your servers and give each one a name, then create a key.
   Leave both permissions ticked: *Receive events* and *Read servers*.
2. **Make a Discord bot.** In the [Discord developer portal](https://discord.com/developers/applications)
   create an application and set its name and picture. Under *Bot*, choose
   *Reset Token* and copy it. Under *OAuth2*, find *OAuth2 URL Generator* and
   tick `bot`, then *View Channels*, *Send Messages*, *Embed Links* and
   *Read Message History*. Open the link at the bottom of that page to add the bot
   to your Discord server.
3. **Open a terminal in this folder**, the one with `README.md` in it. On Windows,
   right-click the folder and choose *Open in Terminal*. On a Mac, right-click it
   and choose *Services, New Terminal at Folder*. All commands below go there.
4. **Fill in the settings.** Make the settings file (on Windows, type `copy`
   instead of `cp`):

   ```sh
   cp .env.example .env
   ```

   Open `.env` in a text editor and paste in the key, the token and the id of the
   channel to post in. For that id, turn on *Developer Mode* in Discord under
   *Settings, Advanced*, then right-click the channel and choose *Copy Channel ID*.
   On a Mac, press Cmd+Shift+. in Finder to see the file.
5. **Run it.**

   ```sh
   python3 -m venv .venv
   .venv/bin/pip install -r requirements.txt
   .venv/bin/python bot.py
   ```

On Windows, write `python` instead of `python3`, and `.venv\Scripts\` instead of
`.venv/bin/`.

Your servers appear in your channel within a few seconds. It stays up to date
while this runs. To start it again by itself after a crash or a reboot, see
[Keep it running](https://enum.gg/docs/developers/starter-bot#keep).

It does not ask Enum for news. It reads your servers once when it connects, and
after that Enum tells it what changed: a map, a player count, an outage. A server
you add to or remove from your project shows within about 10 minutes, or at once
if you restart it.

To see an alert, stop one of your servers. We say it is offline once it has not
answered for at least 3 minutes.

## More than one channel

All your servers share one message in `CHANNEL_ID`. Up to 10 get a card each, which
is as many as Discord allows in a message. More than that become a list. To give some of them a channel
of their own, make a file called `channels.json` next to `README.md`:

```json
{
  "111111111111111111": ["EU 1", "EU 2"],
  "222222222222222222": ["US 1"]
}
```

On the left is a channel id. On the right are the servers it shows: the name the
bot shows, or the id from your project, which never changes. Each channel
gets its own message and the alerts for its own servers. A server you leave out
goes to `CHANNEL_ID`. Then restart the bot.

The channels can be in different Discords. Add the bot to each one with the same
link.

## Change it

What the bot says is all in `bot.py`. To post when the map changes too, find where it says
that a server went offline, and do the same for `server.map_changed`. The new map
is in the event's `data.current`. Every event is listed in the
[docs](https://enum.gg/docs/developers/events), and what they need to know about
the API fits in one file for an AI assistant:
<https://enum.gg/docs/developers.md>

Two things to add when you want them, each a small program to take from: the
[names of who is on](https://enum.gg/docs/developers/examples/player-list) and a
[scoreboard](https://enum.gg/docs/developers/examples/scoreboard).

Stop it and start it again whenever you like: it carries on from the last event it
handled, up to 7 days back. It keeps that, and which messages are the boards, in
`data/`, so keep that folder when you deploy.

The Enum API is free. In return, keep "Powered by enum.gg" on the board, or put it
in your bot's profile or the channel's topic.
