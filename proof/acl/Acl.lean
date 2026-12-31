/-
Access control in dreads: who may do what to which thing.

The model is the access matrix with one place that decides (`allowed`), as `aclRefusal` in source/dreads/acl.d is.
What is proven of it:

  1. nothing gets through without a rule that gives it: command and every object, all from ONE set of permissions
     (`no_access_without_a_rule`); what is not known is refused (`unknown_is_refused`);
  2. taking away never gives (`fewer_sets_never_more`, `narrower_never_more`);
  3. of rules, read from left to right, the last about a command decides, and a rule about a category goes for each
     command and subcommand of it (`minus_category_holds`);
  4. a pattern accepted for a search index has every key the index can have (`prefix_cover_sound`);
  5. whoever has not the right to change rights ends with those they began with, however many requests they and
     others like them make (`no_escalation`).

It says nothing of the code in D: that the code decides as `allowed` does is tested, not proven.
-/
namespace Acl

inductive Mode | read | write | either
deriving DecidableEq, Repr

variable {Cmd Obj Name : Type}

/-- One set of permissions: the root of a user, or a selector. -/
structure Perm (Cmd Obj : Type) where
  run : Cmd → Bool
  read : Obj → Bool
  write : Obj → Bool

def Perm.covers (p : Perm Cmd Obj) (o : Obj) : Mode → Bool
  | .read => p.read o
  | .write => p.write o
  | .either => p.read o || p.write o

/-- What a request reaches. `none`: nobody said it, so it is not known. -/
structure Request (Cmd Obj : Type) where
  cmd : Cmd
  reach : Option (List (Obj × Mode))

def Perm.permits (p : Perm Cmd Obj) (r : Request Cmd Obj) : Bool :=
  match r.reach with
  | none => false
  | some os => p.run r.cmd && os.all fun x => p.covers x.1 x.2

/-- The one place that decides. A user is the sets of permissions they have. -/
def allowed (u : List (Perm Cmd Obj)) (r : Request Cmd Obj) : Bool := u.any fun p => p.permits r

/-! ### 1. Nothing without a rule -/

theorem no_access_without_a_rule (u : List (Perm Cmd Obj)) (r : Request Cmd Obj) (h : allowed u r = true) :
    ∃ p ∈ u, ∃ os, r.reach = some os ∧ p.run r.cmd = true ∧ ∀ x ∈ os, p.covers x.1 x.2 = true := by
  simp only [allowed, List.any_eq_true] at h
  obtain ⟨p, hp, h⟩ := h
  unfold Perm.permits at h
  split at h
  · simp at h
  · rename_i os hos
    simp only [Bool.and_eq_true, List.all_eq_true] at h
    exact ⟨p, hp, os, hos, h.1, h.2⟩

theorem unknown_is_refused (u : List (Perm Cmd Obj)) (c : Cmd) : allowed u ⟨c, none⟩ = false := by
  simp [allowed, Perm.permits]

theorem nobody_may_nothing (r : Request Cmd Obj) : allowed ([] : List (Perm Cmd Obj)) r = false := rfl

/-! ### 2. Taking away never gives -/

theorem fewer_sets_never_more (u v : List (Perm Cmd Obj)) (sub : ∀ p ∈ v, p ∈ u) (r : Request Cmd Obj)
    (h : allowed v r = true) : allowed u r = true := by
  simp only [allowed, List.any_eq_true] at *
  obtain ⟨p, hp, h⟩ := h
  exact ⟨p, sub p hp, h⟩

def Perm.le (p q : Perm Cmd Obj) : Prop :=
  (∀ c, p.run c = true → q.run c = true) ∧ (∀ o, p.read o = true → q.read o = true)
    ∧ (∀ o, p.write o = true → q.write o = true)

theorem narrower_never_more (p q : Perm Cmd Obj) (le : p.le q) (r : Request Cmd Obj) (h : p.permits r = true) :
    q.permits r = true := by
  unfold Perm.permits at *
  split at h
  · simp at h
  · simp only [Bool.and_eq_true, List.all_eq_true] at *
    refine ⟨le.1 _ h.1, fun x hx => ?_⟩
    have := h.2 x hx
    revert this
    cases x.2 <;> simp only [Perm.covers, Bool.or_eq_true]
    · exact le.2.1 _
    · exact le.2.2 _
    · exact fun h => h.elim (fun h => .inl (le.2.1 _ h)) fun h => .inr (le.2.2 _ h)

/-! ### 3. Rules, from left to right -/

/-- A rule: give or take what `about` tells. Of a command with parts, `Cmd` is the part (`config|set`). -/
structure Rule (Cmd : Type) where
  give : Bool
  about : Cmd → Bool

def apply (rules : List (Rule Cmd)) (c : Cmd) : Bool :=
  rules.foldl (fun was r => if r.about c then r.give else was) false

theorem foldl_quiet (rules : List (Rule Cmd)) (c : Cmd) (was : Bool)
    (h : ∀ r ∈ rules, r.about c = true → r.give = false) (hw : was = false) :
    rules.foldl (fun was r => if r.about c then r.give else was) was = false := by
  induction rules generalizing was with
  | nil => simpa using hw
  | cons r rs ih =>
    simp only [List.foldl_cons]
    apply ih
    · exact fun x hx => h x (List.mem_cons_of_mem _ hx)
    · split
      · exact h r List.mem_cons_self (by assumption)
      · exact hw

/-- `... -@category ...`: whatever was given before, a command of the category is refused, unless a rule AFTER it
gives that very command back. The hole of 0.13.13 was that `about` did not tell the parts of a command. -/
theorem minus_category_holds (before after : List (Rule Cmd)) (category : Cmd → Bool) (c : Cmd) (hc : category c = true)
    (h : ∀ r ∈ after, r.about c = true → r.give = false) :
    apply (before ++ ⟨false, category⟩ :: after) c = false := by
  unfold apply
  rw [List.foldl_append, List.foldl_cons]
  exact foldl_quiet after c _ h (by simp [hc])

theorem nothing_given_nothing_run (rules : List (Rule Cmd)) (c : Cmd) (h : ∀ r ∈ rules, r.about c = true → r.give = false) :
    apply rules c = false := foldl_quiet rules c false h rfl

/-! ### 4. Key patterns and the prefixes of an index -/

/-- Glob patterns, of `*`, `?` and plain characters. (`[...]` and `\` are never accepted for an index.) -/
inductive Pat | star | one | lit (c : Char)
deriving DecidableEq

inductive Matches : List Pat → List Char → Prop
  | nil : Matches [] []
  | lit {c ps cs} : Matches ps cs → Matches (.lit c :: ps) (c :: cs)
  | one {c ps cs} : Matches ps cs → Matches (.one :: ps) (c :: cs)
  | skip {ps cs} : Matches ps cs → Matches (.star :: ps) cs
  | more {c ps cs} : Matches (.star :: ps) cs → Matches (.star :: ps) (c :: cs)

theorem star_all (cs : List Char) : Matches [.star] cs := by
  induction cs with
  | nil => exact .skip .nil
  | cons c cs ih => exact .more ih

/-- `rootMayPrefix`: the pattern is `begin` and a `*`, and `begin` is the beginning of the prefix. -/
def mayPrefix (begin_ pre : List Char) : Prop := begin_ <+: pre

theorem prefix_cover_sound (begin_ pre key : List Char) (h : mayPrefix begin_ pre) (hk : pre <+: key) :
    Matches (begin_.map .lit ++ [.star]) key := by
  obtain ⟨rest, rfl⟩ := h.trans hk
  induction begin_ generalizing pre with
  | nil => simpa using star_all rest
  | cons c cs ih =>
    simp only [List.map_cons, List.cons_append]
    exact .lit (ih cs (List.prefix_refl cs) (List.prefix_append cs rest))

/-! ### 5. Nobody makes themselves more than they are -/

/-- What requests do to the users: only `setUsers` changes them, and it is asked about like any other. -/
inductive Step (Name Cmd Obj : Type)
  | setUsers (new : Name → List (Perm Cmd Obj))
  | other (r : Request Cmd Obj)

/-- One request by `who`, with `change` the command that changes users (ACL SETUSER and what does as much). -/
def step (change : Cmd) (users : Name → List (Perm Cmd Obj)) (who : Name) : Step Name Cmd Obj → (Name → List (Perm Cmd Obj))
  | .setUsers new => if allowed (users who) ⟨change, some []⟩ then new else users
  | .other _ => users

def run (change : Cmd) (users : Name → List (Perm Cmd Obj)) : List (Name × Step Name Cmd Obj) → (Name → List (Perm Cmd Obj))
  | [] => users
  | (who, s) :: more => run change (step change users who s) more

theorem no_escalation (change : Cmd) (users : Name → List (Perm Cmd Obj)) (reqs : List (Name × Step Name Cmd Obj))
    (h : ∀ x ∈ reqs, ∀ p ∈ users x.1, p.run change = false) : run change users reqs = users := by
  induction reqs with
  | nil => rfl
  | cons x more ih =>
    obtain ⟨who, s⟩ := x
    have same : step change users who s = users := by
      cases s with
      | other r => rfl
      | setUsers new =>
        have no : allowed (users who) ⟨change, some []⟩ = false := by
          simp only [allowed, List.any_eq_false, Perm.permits, List.all_nil, Bool.and_true]
          intro p hp
          simp [h (who, .setUsers new) List.mem_cons_self p hp]
        simp [step, no]
    show run change (step change users who s) more = users
    rw [same]
    exact ih fun y hy => h y (List.mem_cons_of_mem _ hy)

end Acl

#print axioms Acl.no_access_without_a_rule
#print axioms Acl.minus_category_holds
#print axioms Acl.prefix_cover_sound
#print axioms Acl.no_escalation
