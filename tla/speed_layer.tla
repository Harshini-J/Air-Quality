---- MODULE speed_layer ----
(***************************************************************************)
(* HOW TO RUN                                                              *)
(*   The air quality app's speed layer (StreamAirQuality.scala): Spark     *)
(*   tasks take AirNow readings from the airquality_harshinij topic in     *)
(*   parallel. For each reading a task                                     *)
(*     Get       - reads the hour of the last reading counted for that     *)
(*                 site from harshinij_aq_latest,                          *)
(*     Increment - if this reading is newer, adds it to the site's         *)
(*                 counters in harshinij_aq_county_hour (atomic),          *)
(*     Put       - and records its hour in harshinij_aq_latest.            *)
(*   The feeder asks AirNow for the last two hours every hour, so most     *)
(*   readings arrive twice; the Get/Put check is what skips the repeat.    *)
(*   Modelled: one site, two Spark tasks, and three messages - the 1 AM    *)
(*   reading twice and the 2 AM reading once.                              *)
(*                                                                         *)
(*   As written (KeyBySite = TRUE, as in the feeder: messages keyed by     *)
(*   site, so one task reads a site's messages in order): Correct passes,  *)
(*   45 states generated, 30 distinct.                                     *)
(*                                                                         *)
(*   Try 1: KeyBySite = FALSE (messages land in any partition). Fails:     *)
(*   tasks handle the same site at once. Both copies of the 1 AM reading   *)
(*   can Get before either Puts and both Increment (counted twice), or     *)
(*   the 2 AM reading is counted first and the 1 AM one then looks old     *)
(*   (never counted). The check-then-act is only safe with one task per    *)
(*   site.                                                                 *)
(*                                                                         *)
(*   Try 2: KeyBySite = TRUE, but put the 2 AM message first. Fails: the   *)
(*   1 AM reading is skipped. So each site's readings must reach Kafka     *)
(*   oldest first, which is why the feeder sorts them by hour.             *)
(*                                                                         *)
(* VS Code (Command Palette, from the View menu):                          *)
(*   1. "TLA+: Parse module"  - translate PlusCal (re-run after edits)     *)
(*   2. "TLA+: Check model with TLC"                                       *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

KeyBySite == TRUE

Tasks == {"task1", "task2"}                \* Spark tasks, one per partition

\* Messages in the order the feeder sent them: hour of the reading, value
Msgs == << [utc |-> 1, value |-> 7],       \* 1 AM, from the first run
           [utc |-> 1, value |-> 7],       \* 1 AM again, from the next run
           [utc |-> 2, value |-> 9] >>     \* 2 AM, from the next run

\* Each reading counted once
Expected == [readings |-> 2, total |-> 7 + 9]

\* Which task gets each message
Assignments == IF KeyBySite
               THEN {[i \in DOMAIN Msgs |-> "task1"]}
               ELSE [DOMAIN Msgs -> Tasks]

Min(S) == CHOOSE x \in S: \A y \in S: x <= y

(*--algorithm speed_layer
variables
  assign \in Assignments,
  todo = DOMAIN Msgs,                       \* messages not yet processed
  counter = [readings |-> 0, total |-> 0],  \* reading:readings, reading:value_total_milli
  latest = 0;                               \* now:utc for the site, 0 = none yet

define
  Mine(t) == {i \in todo: assign[i] = t}
  AllDone == todo = {} /\ \A t \in Tasks: pc[t] = "Done"
  Correct == AllDone => counter = Expected
end define;

process task \in Tasks
variables i = 0, seen = 0;
begin
  Take:
    while Mine(self) # {} do
      \* a partition's messages are read in order
      i := Min(Mine(self));
      todo := todo \ {i};

      \* Get: the hour of the last reading counted for this site
      Get:
        seen := latest;

      Check:
        if Msgs[i].utc > seen then
          \* Increment: HBase applies it as one atomic step
          Increment:
            counter := [readings |-> counter.readings + 1,
                        total    |-> counter.total + Msgs[i].value];
          \* Put: remember this reading's hour
          Put:
            latest := Msgs[i].utc;
        end if;
    end while;
end process;
end algorithm; *)
\* BEGIN TRANSLATION (chksum(pcal) = "5f31ca5d" /\ chksum(tla) = "407a82c8")
VARIABLES pc, assign, todo, counter, latest

(* define statement *)
Mine(t) == {i \in todo: assign[i] = t}
AllDone == todo = {} /\ \A t \in Tasks: pc[t] = "Done"
Correct == AllDone => counter = Expected

VARIABLES i, seen

vars == << pc, assign, todo, counter, latest, i, seen >>

ProcSet == (Tasks)

Init == (* Global variables *)
        /\ assign \in Assignments
        /\ todo = DOMAIN Msgs
        /\ counter = [readings |-> 0, total |-> 0]
        /\ latest = 0
        (* Process task *)
        /\ i = [self \in Tasks |-> 0]
        /\ seen = [self \in Tasks |-> 0]
        /\ pc = [self \in ProcSet |-> "Take"]

Take(self) == /\ pc[self] = "Take"
              /\ IF Mine(self) # {}
                    THEN /\ i' = [i EXCEPT ![self] = Min(Mine(self))]
                         /\ todo' = todo \ {i'[self]}
                         /\ pc' = [pc EXCEPT ![self] = "Get"]
                    ELSE /\ pc' = [pc EXCEPT ![self] = "Done"]
                         /\ UNCHANGED << todo, i >>
              /\ UNCHANGED << assign, counter, latest, seen >>

Get(self) == /\ pc[self] = "Get"
             /\ seen' = [seen EXCEPT ![self] = latest]
             /\ pc' = [pc EXCEPT ![self] = "Check"]
             /\ UNCHANGED << assign, todo, counter, latest, i >>

Check(self) == /\ pc[self] = "Check"
               /\ IF Msgs[i[self]].utc > seen[self]
                     THEN /\ pc' = [pc EXCEPT ![self] = "Increment"]
                     ELSE /\ pc' = [pc EXCEPT ![self] = "Take"]
               /\ UNCHANGED << assign, todo, counter, latest, i, seen >>

Increment(self) == /\ pc[self] = "Increment"
                   /\ counter' = [readings |-> counter.readings + 1,
                                  total    |-> counter.total + Msgs[i[self]].value]
                   /\ pc' = [pc EXCEPT ![self] = "Put"]
                   /\ UNCHANGED << assign, todo, latest, i, seen >>

Put(self) == /\ pc[self] = "Put"
             /\ latest' = Msgs[i[self]].utc
             /\ pc' = [pc EXCEPT ![self] = "Take"]
             /\ UNCHANGED << assign, todo, counter, i, seen >>

task(self) == Take(self) \/ Get(self) \/ Check(self) \/ Increment(self)
                 \/ Put(self)

(* Allow infinite stuttering to prevent deadlock on termination. *)
Terminating == /\ \A self \in ProcSet: pc[self] = "Done"
               /\ UNCHANGED vars

Next == (\E self \in Tasks: task(self))
           \/ Terminating

Spec == Init /\ [][Next]_vars

Termination == <>(\A self \in ProcSet: pc[self] = "Done")

\* END TRANSLATION 
====
