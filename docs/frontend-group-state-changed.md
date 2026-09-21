# Frontend: `group:state:changed`

Implementation spec for **group management** socket events.
Hand this to the messenger client team (web / iOS / Android).

**Audience.** Frontend / mobile clients.

You **do not send** this event. There is no inbound equivalent and no
ACK. Listen only.

---

## How to listen

All group-management updates share **one** socket event name.

1. Listen on the fixed channel `message`.
2. Switch on `envelope.event === "group:state:changed"`.
3. Switch on `envelope.data.action` for the variant.
4. Read `envelope.data.data` (nested) as that action's payload.

Do **not** register a new socket listener per group action. A new
backend variant only adds a new `action` string.

```ts
socket.on("message", (envelope) => {
  if (envelope.event !== "group:state:changed") return;
  if (envelope.status !== "success") return;

  const { action, data } = envelope.data;
  switch (action) {
    case "group.created":
      // ...
      break;
    // ...
  }
});
```

---

## Outer envelope

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "<see table>",
    "data": { }
  }
}
```

| Field | Type | Notes |
| --- | --- | --- |
| `event` | `"group:state:changed"` | Always this string. |
| `status` | `"success"` | Notice, not an error. |
| `data.action` | `string` | Discriminator. Case-sensitive. |
| `data.data` | `object` | Payload for that action. Shape depends on `action`. |

Delivery is **user-addressed**: every live session of each target user
receives the frame. Offline sessions miss it; refresh group state on
next open / reconnect.

`version` (when present) is the group's monotonic version after the
change. Use it to ignore stale frames (`if (incoming.version <= local.version) skip`).

---

## Action catalog

| `action` | Who receives it | What happened | Suggested UI |
| --- | --- | --- | --- |
| `group.created` | Every founding member (`memberIds`) | Group was created | Insert the group in the chat list |
| `group.updated` | Current members | Name / description changed | Update group header |
| `group.settings_updated` | Current members | Permissions / join policy changed | Refresh settings screen |
| `group.you_were_added` | The newly added user(s) | **You** were added | Insert the group; open or badge it |
| `group.member_added` | Other current members | Someone else was added | Append those `userIds` to the roster |
| `group.you_were_removed` | The removed user | **You** were kicked | Remove the group from the list |
| `group.member_removed` | Other current members | Someone else was kicked | Drop that `userId` from the roster |
| `group.you_left` | The user who left | **You** left (voluntary) | Remove the group from the list |
| `group.member_left` | Other current members | Someone else left | Drop that `userId` from the roster |
| `group.your_role_changed` | The affected member only | **Your** role changed | Update your role badge / permissions |
| `group.member_role_changed` | Other current members | Someone else's role changed | Update that `userId`'s role on the roster |
| `group.you_became_owner` | The new owner only | **You** are now owner | Refresh as owner |
| `group.ownership_transferred` | Other current members | Someone else became owner | Set `newOwnerId` as owner; demote `previousOwnerId` |
| `group.deleted` | Every member in `memberIds` | Group was deleted | Remove the group from the list |

`you_*` frames are personal. Roster frames (`member_added` /
`member_removed` / `member_left` / `member_role_changed` /
`ownership_transferred`) are for everyone else in the group and
**never** include the subject user in the recipient set.

---

## Enums

### Member role (`role` / `fromRole` / `toRole`)

| Value | Meaning |
| --- | --- |
| `0` | unspecified |
| `1` | owner |
| `2` | admin |
| `3` | member |

### Join policy (`joinPolicy`)

| Value | Meaning |
| --- | --- |
| `0` | unspecified |
| `1` | invite only |
| `2` | anyone |

---

## Payloads

JSON field names are camelCase and case-sensitive.

### `group.created`

Sent to every user in `memberIds` (including the owner).

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.created",
    "data": {
      "description": "apto",
      "groupId": "01a0811a-a01a-785c-b88d-3acb78ac8578",
      "maxMembers": 200,
      "memberIds": ["u1", "u2", "u3"],
      "membersCount": 3,
      "name": "bene",
      "ownerId": "u1",
      "version": 1
    }
  }
}
```

| Field | Type | Notes |
| --- | --- | --- |
| `groupId` | `string` | New group id |
| `name` | `string` | Group title |
| `description` | `string` | May be empty |
| `ownerId` | `string` | Owner user id |
| `memberIds` | `string[]` | Founding roster, including owner |
| `membersCount` | `number` | `memberIds.length` on the producer contract |
| `maxMembers` | `number` | Cap |
| `version` | `number` | Initial group version (typically `1`) |

---

### `group.updated`

Sent to every current member.

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.updated",
    "data": {
      "groupId": "01a0811a-a01a-785c-b88d-3acb78ac8578",
      "name": "aperiam",
      "description": "vinculuma1",
      "version": 4
    }
  }
}
```

| Field | Type |
| --- | --- |
| `groupId` | `string` |
| `name` | `string` |
| `description` | `string` |
| `version` | `number` |

Patch local `name` / `description`. Ignore if `version` is not newer.

---

### `group.settings_updated`

Sent to every current member.

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.settings_updated",
    "data": {
      "groupId": "01a0811a-a01a-785c-b88d-3acb78ac8578",
      "joinPolicy": 2,
      "addOtherMembers": true,
      "editGroupSettings": false,
      "inviteViaLink": false,
      "sendNewMessages": false,
      "version": 7
    }
  }
}
```

| Field | Type |
| --- | --- |
| `groupId` | `string` |
| `joinPolicy` | `number` (see enum) |
| `addOtherMembers` | `boolean` |
| `editGroupSettings` | `boolean` |
| `inviteViaLink` | `boolean` |
| `sendNewMessages` | `boolean` |
| `version` | `number` |

Replace local settings with this object. These are the live
permissions, not a diff.

---

### `group.you_were_added`

Sent only to the users in the Kafka `userIds` list (the people who
just joined). Each recipient already knows their own user id.

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.you_were_added",
    "data": {
      "groupId": "01a0811a-a01a-785c-b88d-3acb78ac8578",
      "version": 8
    }
  }
}
```

Typical client: fetch group info + members, then insert the chat.

---

### `group.member_added`

Sent to **other** current members, not to the people who were added.

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.member_added",
    "data": {
      "groupId": "01a0811a-a01a-785c-b88d-3acb78ac8578",
      "userIds": [
        "01a07ae6-118c-74fd-9071-0bcd2bcf717c",
        "01a07ae6-118c-7f5d-ae42-242ee08de081"
      ],
      "version": 8
    }
  }
}
```

Append `userIds` to the local roster. Role of the new members is **not**
on this socket payload; fetch member details if the UI needs role /
title.

---

### `group.you_were_removed`

Sent only to the kicked user. Distinct from `group.you_left`
(voluntary leave).

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.you_were_removed",
    "data": {
      "groupId": "01a0811a-a01a-785c-b88d-3acb78ac8578"
    }
  }
}
```

No `version`. Remove the group from the list and drop local member
cache for that `groupId`.

---

### `group.member_removed`

Sent to **other** current members.

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.member_removed",
    "data": {
      "groupId": "01a0811a-a01a-785c-b88d-3acb78ac8578",
      "userId": "01a07ae6-118c-7f5d-ae42-242ee08de081",
      "version": 10
    }
  }
}
```

Drop `userId` from the roster. Do not treat this as "I was removed".

---

### `group.you_left`

Sent only to the user who left. Distinct from `group.you_were_removed`
(kick).

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.you_left",
    "data": {
      "groupId": "01a0811a-a01a-785c-b88d-3acb78ac8578"
    }
  }
}
```

No `version`. Remove the group locally (same as after a successful
leave request).

---

### `group.member_left`

Sent to **other** current members.

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.member_left",
    "data": {
      "groupId": "01a0811a-a01a-785c-b88d-3acb78ac8578",
      "userId": "01a07ae6-118c-70a0-a9b7-47aa99985cc3",
      "version": 11
    }
  }
}
```

Drop `userId` from the roster.

---

### `group.your_role_changed`

Sent only to the member whose role changed. Each recipient already
knows their own user id.

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.your_role_changed",
    "data": {
      "groupId": "01a08105-17fe-7b71-9340-1eba4bb3b4d0",
      "fromRole": 3,
      "toRole": 2,
      "version": 2
    }
  }
}
```

| Field | Type |
| --- | --- |
| `groupId` | `string` |
| `fromRole` | `number` (see enum) |
| `toRole` | `number` (see enum) |
| `version` | `number` |

Update **your** role for that group. Recompute which admin actions
the UI allows.

---

### `group.member_role_changed`

Sent to **other** current members, not to the user whose role changed.

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.member_role_changed",
    "data": {
      "groupId": "01a08105-17fe-7b71-9340-1eba4bb3b4d0",
      "userId": "01a07ae6-118c-7107-8cf8-b4cc931afe4a",
      "fromRole": 3,
      "toRole": 2,
      "version": 2
    }
  }
}
```

Update `userId`'s role on the local roster (`fromRole` → `toRole`).
Do not treat this as "my role changed".

---

### `group.you_became_owner`

Sent only to the new owner. Each recipient already knows their own
user id.

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.you_became_owner",
    "data": {
      "groupId": "01a080ce-e6ee-7900-8b13-13e189416e23",
      "version": 2
    }
  }
}
```

Set local role to owner (`1`) for that group and refresh settings.

---

### `group.ownership_transferred`

Sent to **other** current members, not to the new owner (the previous
owner does receive this frame).

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.ownership_transferred",
    "data": {
      "groupId": "01a080ce-e6ee-7900-8b13-13e189416e23",
      "newOwnerId": "01a07ae6-118c-70a0-a9b7-47aa99985cc3",
      "previousOwnerId": "01a03f34-badc-73bd-8651-1e512a76d417",
      "version": 2
    }
  }
}
```

Set `newOwnerId`'s role to owner (`1`). Treat `previousOwnerId` as no
longer owner (typically admin). Do not treat this as "I became owner".

---

### `group.deleted`

Sent to every user in `memberIds` (the roster at delete time).

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.deleted",
    "data": {
      "deletedBy": "u1",
      "groupId": "01a0811a-a01a-785c-b88d-3acb78ac8578",
      "version": 12
    }
  }
}
```

| Field | Type | Notes |
| --- | --- | --- |
| `groupId` | `string` | Deleted group id |
| `deletedBy` | `string` | User id of the actor who deleted the group |
| `version` | `number` | Group version after the delete |

Remove the group from the local chat list. Do not wait for a later
`you_were_removed` / `you_left`.

---

## TypeScript sketch

```ts
type GroupStateChangedEnvelope = {
  event: "group:state:changed";
  status: "success";
  data: GroupStateChangedPayload;
};

type GroupStateChangedPayload =
  | { action: "group.created"; data: GroupCreatedData }
  | { action: "group.updated"; data: GroupUpdatedData }
  | { action: "group.settings_updated"; data: GroupSettingsUpdatedData }
  | { action: "group.you_were_added"; data: { groupId: string; version: number } }
  | { action: "group.member_added"; data: { groupId: string; userIds: string[]; version: number } }
  | { action: "group.you_were_removed"; data: { groupId: string } }
  | { action: "group.member_removed"; data: { groupId: string; userId: string; version: number } }
  | { action: "group.you_left"; data: { groupId: string } }
  | { action: "group.member_left"; data: { groupId: string; userId: string; version: number } }
  | { action: "group.your_role_changed"; data: { groupId: string; fromRole: number; toRole: number; version: number } }
  | { action: "group.member_role_changed"; data: { groupId: string; userId: string; fromRole: number; toRole: number; version: number } }
  | { action: "group.you_became_owner"; data: { groupId: string; version: number } }
  | { action: "group.ownership_transferred"; data: { groupId: string; newOwnerId: string; previousOwnerId: string; version: number } }
  | { action: "group.deleted"; data: { groupId: string; deletedBy: string; version: number } };

type GroupCreatedData = {
  groupId: string;
  description: string;
  maxMembers: number;
  memberIds: string[];
  membersCount: number;
  name: string;
  ownerId: string;
  version: number;
};

type GroupUpdatedData = {
  groupId: string;
  name: string;
  description: string;
  version: number;
};

type GroupSettingsUpdatedData = {
  groupId: string;
  joinPolicy: number;
  addOtherMembers: boolean;
  editGroupSettings: boolean;
  inviteViaLink: boolean;
  sendNewMessages: boolean;
  version: number;
};
```

Unknown `action` values: ignore (log). Do not crash. New variants may
land without a client release.

---

## Client checklist

- [ ] One listener for `event === "group:state:changed"`.
- [ ] Switch on `data.action`; ignore unknown actions.
- [ ] `you_were_removed` vs `you_left`: different copy (kicked vs left).
- [ ] `you_were_added` vs `member_added`: insert group vs update roster.
- [ ] `member_removed` / `member_left`: never remove **your** membership
      from those frames; only drop `data.userId`.
- [ ] `your_role_changed` vs `member_role_changed`: update **your**
      permissions vs update that `userId`'s role on the roster.
- [ ] `you_became_owner` vs `ownership_transferred`: refresh as owner
      vs set `newOwnerId` as owner and demote `previousOwnerId`.
- [ ] `group.deleted`: remove the group from the list for every
      recipient; this is not a personal kick / leave.
- [ ] Apply `version` when present; skip older frames.
- [ ] If the group is not in local state and the action is not
      `group.created` / `group.you_were_added`, ignore or lazy-fetch.
- [ ] Multi-device: every connected device of the target user gets the
      same frame. Idempotent reducers.
