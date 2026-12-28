// Package enum is for Discord bots, dashboards and scripts that show game
// servers. Enum (https://enum.gg) checks your servers about every 30 seconds and
// tells your program when one goes offline, comes back, changes map or gets a
// player.
//
// Start with NewClient. Client.Stream gives events as they happen and can keep
// the state of your servers, so there is nothing to ask again and again.
package enum
