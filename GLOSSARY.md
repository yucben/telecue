# Telecue

An always-on mobile external brain acting as a real-time Seller co-pilot for builders and founders: it listens to live conversations, surfaces glanceable cues for blind spots, objections, and requirement discovery, and synthesizes an end-of-day review.

## Language

**Owner**:
The builder/founder carrying Telecue whose enrolled voiceprint distinguishes their speech from everyone else in the room.
_Avoid_: User, speaker 0, me

**Interlocutor**:
Anyone other than the **Owner** speaking within range of Telecue during a **Session** (such as a client, prospect, partner, or stakeholder).
_Avoid_: Other user, guest, participant

**Seller Profile**:
The **Owner**'s domain expertise, known knowledge boundaries, and explicit commercial fact boundaries (confirmed capabilities, pricing, and delivery limits) used to suppress trivia, prevent hallucinated promises, and tailor **Cues**.
_Avoid_: Prompt, system instructions, bio, settings

**Session**:
An explicitly controlled listening span managed by the **Owner** (`Active`, `Paused`, or `Ended`) during which **Utterances** are captured and **Cues** may be surfaced.
_Avoid_: Recording, call, meeting, thread

**Utterance**:
A transcribed stretch of spoken audio within a **Session**, attributed to the **Owner**, an **Interlocutor**, or marked uncertain when voiceprint confidence is low.
_Avoid_: Transcript line, audio clip, message

**Cue**:
A glanceable live prompt surfaced during a **Session** in one of three forms: rescuing an objection or knowledge blind spot, decoding an unfamiliar concept, or highlighting requirement gaps and high-leverage follow-up questions.
_Avoid_: Notification, toast, alert, reply

**Daily Review**:
An end-of-day synthesis of the **Owner**'s conversations built from captured **Utterances** and surfaced **Cues**, focused on new knowledge, requirement insights, **Owner** commitments, and Seller communication upgrades.
_Avoid_: Daily log, report, history
