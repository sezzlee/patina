"""Authored alternatives for synthetic museum tenders. No references enter the prose."""

from typing import NamedTuple


class Term(NamedTuple):
    rule: str
    meets: tuple[str, ...]
    misses: tuple[str, ...]


# Each pair expresses the same distinction several ways. Both sides appear
# in long offers, including clean ones. Scope and amendments decide which binds.
TERMS = {
    "V": Term(
        "Acceptance remains open through 31 March 2031 inclusive.",
        (
            "We will honour a signature received at any time in the first quarter of 2031. Our spring circular may reach you earlier.",
            "Only from 1 April 2031 can the sales desk decline a new acceptance on grounds of expiry.",
            "The purchasing office has the whole of March 2031 to accept, including its last day. A receipt can follow in April.",
            "Our price book turns over at midnight between March and April 2031. The offer stays open until that change.",
        ),
        (
            "The closing date printed as 31 March 2031 is for filing only. We take new acceptances up to the evening before.",
            "No signature received on or after the last day of the first quarter of 2031 will bind the workshop.",
            "The office stays open until April, although the last opportunity to take up this quotation is 30 Mar ’31.",
            "A countersignature in March 2031 suffices except on the final two days, which are reserved for reconciliation.",
        ),
    ),
    "D": Term(
        "Installed and ready for exhibits by 15 May 2031 inclusive. Dispatch alone is insufficient.",
        (
            "We set aside 16 May for staff training. The plinths will be level and the cases released for loading the day before.",
            "The last seal test is due on 14 May. You have our guarantee that objects can go in that evening.",
            "Fitters leave on May 15 after handing over fully usable cabinets. The later visit concerns only the packing waste.",
            "Our deadline for the registrar to be able to dress the displays is the end of the first fortnight in May.",
        ),
        (
            "The cases reach the loading bay by 15 May. The fitting crew follows the next morning and only then can objects go in.",
            "We commit to dispatch by May 12. The estimate of a working installation by the fifteenth carries no guarantee.",
            "Installation ends on May 14 but the sealant needs three full days before we release the interior for use.",
            "May 15 is the deadline for assembly. The cases themselves remain under test through the sixteenth.",
        ),
    ),
    "L": Term(
        "Supplier liability for damage to exhibits covers at least twice the price per cabinet per incident.",
        (
            "For harm to objects on show our exposure on each occurrence is the full price of a pair of cabinets.",
            "The single-unit fee limits claims for damage to walls. Loss or damage to the contents of the displays is uncapped.",
            "A fresh allowance of 200 percent of the individual cabinet charge applies to damage to exhibits at each incident.",
            "We answer for damage to displayed objects up to three times the unit rate on each occasion, regardless of prior claims.",
        ),
        (
            "We cover damage to the building up to three unit fees per event. For the exhibits inside the cases the ceiling is one unit fee.",
            "For each incident affecting exhibits we allow the price of a pair less the price of half a cabinet.",
            "We cap liability for exhibit damage at twice the unit charge, shared across all incidents for the duration of the show.",
            "Damage to objects on display attracts a separate limit of 150 percent of the unit fee on any one occasion.",
        ),
    ),
    "W": Term(
        "Free defect repair includes parts and labour for at least 24 months from handover.",
        (
            "In the first two years following handover we absorb both the fitter’s time and the cost of components for faults.",
            "Parts and workmanship on defects come at our expense for eight quarters after delivery into your hands.",
            "The guarantee runs for thirty months from handover. Neither replacement materials nor repair hours appear on your bill.",
            "We charge for fault repairs, time and parts alike, only from the third anniversary of handover.",
        ),
        (
            "The two-year guarantee from handover covers replacement parts throughout. After month twelve we bill the technician’s time.",
            "For seven quarters after handover, all parts and repair work on faults are free. Normal rates resume thereafter.",
            "We stand behind our work for three years from handover, with replacement components at cost in years two and three.",
            "The cover for faults includes both labour and spares for two years starting when work begins, a month before handover.",
        ),
    ),
    "K": Term(
        "At handover the museum gets at least two working keys per cabinet at no extra charge.",
        (
            "A duplicate travels with every original to the handover desk. Both operate the lock and are included in the fee.",
            "The registrar and the duty officer each receive a working key to every cabinet on handover, at our expense.",
            "We keep the master. Each lock also comes with a set of three cut keys for your team, included at handover.",
            "Four working keys are divided evenly between the two cases when we hand them over. There is no line charge.",
        ),
        (
            "Our handover envelope includes the working key and a matching blank for each lock. Cutting comes later.",
            "Two keys are cut per cabinet at our expense. The workshop retains one of each pair when the registrar signs.",
            "One key per lock is included on delivery. A duplicate can accompany it at handover for a small cutting fee.",
            "Only one key per cabinet is available at handover. A free spare for each leaves by post a week later.",
        ),
    ),
    "P": Term(
        "A supplier delay earns an automatic credit for every calendar day late starting on day one.",
        (
            "Our accounts desk deducts a daily sum without a claim from the first missed day, weekends and holidays included.",
            "Every date on the calendar beyond our promised readiness date reduces the invoice automatically, even during closure.",
            "No notice is needed to collect for late fitting. A credit accrues each day from the outset whether the hall opens or not.",
            "A daily rebate runs by default from the day after the deadline through completion. There are no excluded dates.",
        ),
        (
            "The invoice falls automatically for every day of delay from the outset except days when the bank is closed.",
            "We allow a daily credit from the first calendar day of delay on receipt of a claim signed by the curator.",
            "The daily deduction is automatic, including weekends. We disregard the first twenty-four hours after the due date.",
            "Our office issues a credit for each complete week of delay without prompting. Broken weeks carry no allowance.",
        ),
    ),
    "T": Term(
        "The supplier bears accidental damage risk to the cabinet until installation is complete.",
        (
            "The dock receipt records numbers only. Accidental damage stays on our account until the fitter has finished installation.",
            "If a cabinet suffers accidental damage during transport or fitting we pay for it. Your risk begins after installation.",
            "Our cover follows the cabinets through the last fixing. The museum takes the risk of accidents only once fitting ends.",
            "We carry the consequences of mishaps all the way to sign-off, which follows the completed installation.",
        ),
        (
            "We insure the trip in full. Once the cases cross your threshold any accidental breakage during fitting is yours.",
            "Our freight cover extends to the last fixing except for accidental damage while lifting onto the plinth, at your risk.",
            "A signature at the loading bay transfers the risk of accidents to you, even if our installation crew is still en route.",
            "We pay for accidental damage up to the start of installation. From the first tool on site your policy responds.",
        ),
    ),
    "C": Term(
        "An independent laboratory certifies the finished cabinet for emissions before any exhibits go in.",
        (
            "A laboratory unrelated to either party signs the emissions certificate for each completed case before it can be filled.",
            "Loading awaits clearance on vapours from an outside test house, independent of us and the museum, on the assembled unit.",
            "An independent lab tests the complete enclosure for off-gassing and issues its certificate before the first object enters.",
            "No exhibit enters a cabinet until an independent testing laboratory certifies emissions from the finished assembly.",
        ),
        (
            "An independent lab certifies emissions from the raw boards. Our own bench alone clears the finished case before loading.",
            "An outside lab independent of both parties certifies the complete unit for emissions a week after the objects go in.",
            "Our laboratory operates in a separate building but belongs to the workshop. Its emissions certificate alone releases the finished case.",
            "An independent laboratory clears the completed case for strength before use. Vapours are assessed only by our fitters.",
        ),
    ),
    "S": Term(
        "Any outside installer needs prior written consent from the museum.",
        (
            "We use our payroll crew exclusively for fitting. Passing any installation work to another firm is prohibited.",
            "Outside hands may pack the van. For fitting we need a letter of approval from the museum before any of them starts.",
            "Every outside installer, even the relief fitter from our partner shop, needs your advance approval by signed note or email.",
            "We cannot bring in another installer until the museum has given written leave. That includes short cover shifts.",
        ),
        (
            "We send the museum a written list of outside fitters in advance. They can start without waiting for a reply.",
            "An outside installer needs the museum’s permission before starting. A phone call alone suffices in urgent cases.",
            "Written approval precedes outside installation work except when our regular relief contractor takes a shift without clearance.",
            "Outside crews begin only after written clearance from our own supervisor. The museum receives a copy for its records.",
        ),
    ),
}


class Option(NamedTuple):
    labels: tuple[str, str]
    descriptions: tuple[str, ...]


# The configuration is evidence, not a list of flags. Names in the schedules
# need not repeat the vocabulary of the drawing or correspondence.
FEATURES = (
    (
        Option(
            ("wheeled bases", "mobile units"),
            (
                "Each foot has a little brake pedal. Release all four and one person can roll the case out for cleaning.",
                "The architect wanted bolts through the floor. Conservation refused and the final sketch shows locking castors instead.",
                "Moving the display across the hall takes no lifting gear. The wheels hide behind a removable apron.",
            ),
        ),
        Option(
            ("fixed bases", "anchored units"),
            (
                "The castors on the mock-up were for the photographer. On site each foot is screwed down through the parquet.",
                "After levelling we drill for permanent anchors. Relocation would involve patching the floor and a new survey.",
                "The final drawing omits the wheels in favour of a shoe bolted into the slab at each corner.",
            ),
        ),
    ),
    (
        Option(
            ("internal lighting", "lit interiors"),
            (
                "A row of tiny lamps sits inside the upper lip. A diffuser keeps reflections off the labels.",
                "We abandoned the ceiling spots as the sole light source. A narrow luminous strip now runs inside each door.",
                "The objects are lit from within the enclosure. The gallery dimmer also controls this circuit.",
            ),
        ),
        Option(
            ("cases without built-in lamps", "externally lit cases"),
            (
                "The ceiling spots do all the work. Inside the case even a low wattage lamp would raise the temperature too far.",
                "Please strike the internal lamps from the drawing. Light for the objects comes solely from the gallery track.",
                "The recess once intended for a light strip stays empty. Only the skylight illuminates the exhibits.",
            ),
        ),
    ),
    (
        Option(
            ("top access", "opening lids"),
            (
                "The sides are sealed to keep out dust. Changing a label means lifting the lid with the two recessed handles.",
                "We dispensed with the front doors. The keeper reaches in from above after raising the hinged roof.",
                "All four upright panels are bonded in place. Access is through the horizontal pane over the display.",
            ),
        ),
        Option(
            ("front access", "opening fronts"),
            (
                "The top is bonded to the sides. Loading takes place through a sliding panel facing the visitor.",
                "The lifting lid was awkward for the registrar. The revised case opens only on the face nearest the public.",
                "Our joiner fixed the roof permanently and hung the front pane on concealed hinges for changing displays.",
            ),
        ),
    ),
    (
        Option(
            ("upstairs sites", "upper galleries"),
            (
                "The van stops at street level. The cases go up two flights to their final positions beside the balcony rail.",
                "The lift is booked for the climb to the exhibition room directly above the entrance lobby.",
                "The entrance hall was our first choice. The final booking puts the show one floor above it, overlooking the stairwell.",
            ),
        ),
        Option(
            ("street-level sites", "ground floor galleries"),
            (
                "The cases stay on the ground floor beside the ticket office. Only empty packing goes up in the lift.",
                "The upstairs room is closed for replastering. The show now occupies the entrance hall at pavement level.",
                "No stairs or lift separate the street from the final display position on the entrance floor.",
            ),
        ),
    ),
    (
        Option(
            ("metal frames", "alloy surrounds"),
            (
                "The grain on the uprights comes from a printed film. Beneath it the whole frame is extruded aluminium.",
                "The timber sample drew objections about vapours. We settled on a skeleton of brushed stainless steel.",
                "Every structural rail is made of brass, even those under the painted trim. The oak is purely decorative.",
            ),
        ),
        Option(
            ("timber frames", "wooden surrounds"),
            (
                "The silver paint on the rails gives a convincing metallic effect. The entire frame underneath is solid beech.",
                "After the mock-up we exchanged the aluminium skeleton for a surround built entirely of seasoned oak.",
                "Ash posts and rails carry all the weight. The bright metal strips are decorative and form no part of the frame.",
            ),
        ),
    ),
    (
        Option(
            ("alarmed cases", "intrusion sensors"),
            (
                "Lifting a pane trips a silent alarm in the watch room. Security will attend our test before opening.",
                "The bell in the prototype was too loud. A concealed contact on each case now alerts the guard by radio instead.",
                "The guard can tell from the desk which enclosure has been opened. Each one signals intrusion on its own circuit.",
            ),
        ),
        Option(
            ("cases lacking intrusion sensors", "cases without alarms"),
            (
                "The night watch relies on the lock and a paper seal. There is no device to signal that the case has been opened.",
                "The only alarm in the room is on the gallery door. We removed the contacts on the cases after the trial.",
                "A guard makes hourly rounds in lieu of sensors. Opening the cabinet sends no alert.",
            ),
        ),
    ),
    (
        Option(
            ("glass panes", "mineral glazing"),
            (
                "The clear panels are made of toughened glass. The acrylic shown at the meeting was only a lightweight pattern.",
                "For scratch resistance we settled on laminated safety glass for every transparent surface.",
                "The studio weighed plastic against the risk of scuffing. The final order calls for panes from the glassworks, kiln hardened.",
            ),
        ),
        Option(
            ("plastic panes", "polymer glazing"),
            (
                "Acrylic replaces the glass in every clear panel. This reduces the weight on the supports and eases unloading.",
                "The transparent material is a shatterproof plastic throughout. The glass sample went back to the maker.",
                "A sheet of clear polycarbonate forms each window. The curator ruled out mineral glass for this installation.",
            ),
        ),
    ),
    (
        Option(
            ("textile lining", "fabric interiors"),
            (
                "The visible bed beneath the objects is covered in woven linen. A sample from the same roll accompanies the colour proof.",
                "The registrar chose fine wool felt as the inner lining after viewing the unlined mock-up.",
                "We stretch cotton cloth across the entire inner base. None of the painted board below it will show.",
            ),
        ),
        Option(
            ("painted beds", "bare painted interiors"),
            (
                "The bed has a coat of matt paint and nothing over it. The linen swatch relates only to the wall behind the cabinet.",
                "The designer deleted the felt liner. A painted board is now the exposed surface beneath the exhibits.",
                "There is no fabric inside. The objects sit on mounts directly over the painted base.",
            ),
        ),
    ),
)

TITLE = {
    "purchase": (
        "Both cabinets are ours today. When the exhibition closes they enter the museum’s permanent collection of equipment, with title passing to you for no further payment.",
        "The ledgers show these units as workshop assets until opening night. At that point you acquire them outright. The collection van takes back only our blankets.",
        "You own the sketches already. The cabinets themselves pass from our inventory into your ownership at handover, with no obligation to give them back.",
    ),
    "rental": (
        "Your accession numbers identify the objects alone. We retain title to the cabinets throughout and collect them when the show closes.",
        "We take our cases back into stock at the end of the exhibition. The museum may keep the mounts, but at no point does it acquire the enclosures.",
        "The museum has exclusive use until closing night. The cases stay on our asset register as our property even if you later ask for another season.",
    ),
    "refit": (
        "The museum’s own pair comes to our bench for alterations and goes back under the same inventory numbers. Title stays with you throughout.",
        "We own the sample on the drawing desk. The two cabinets covered by this offer are already yours and remain so while we rebuild them.",
        "Your registrar has released two of the museum’s existing cabinets to us for conversion. There is no change in their ownership, even in transit.",
    ),
}


def provision(rng, applies, alternative, feature, selected):
    """Bind the offer to one of two scopes, varying which is the exception."""
    if rng.getrandbits(1):
        applies, alternative = alternative, applies
        selected = 1 - selected
    left = rng.choice(feature[selected].labels)
    right = rng.choice(feature[1 - selected].labels)
    return rng.choice(
        (
            f"Our ordinary position is as follows. {applies} Only for {right} does the following rider replace that undertaking in full. {alternative}",
            f"Schedule extract\n  {left.capitalize()} | {applies}\n  {right.capitalize()} | {alternative}",
            f"Regarding {left}, this is what we can sign. {applies} You asked whether the same goes for {right}. In that event our wording changes to this. {alternative}",
            f"{applies} [*]\n  [*] The preceding entry is confined to {left}. In the other configuration the agreed entry reads as follows. {alternative}",
            f"Under the heading ‘{right}’ the typesetter put the following in error. “{applies}” That belongs under ‘{left}’. The correct entry for ‘{right}’ is “{alternative}”",
            f"{applies} This was agreed across the range at tender stage. The signed addendum substitutes a different commitment solely for {right}. {alternative}",
            f"The line for {left} remains as circulated. {applies} For everything outside that category the parties adopted the counterproposal below. {alternative}",
        )
    )


def amendment(rng, binding, draft):
    return rng.choice(
        (
            f"The minutes record an early proposal. “{draft}” Both parties struck that passage and initialled this replacement. {binding}",
            f"{binding} The suggested revision below was declined and has no force. “{draft}”",
            f"Proof copy | {draft}\nSigned correction replacing that entry | {binding}",
            f"We stand by this undertaking. “{binding}” Disregard the wording left on the order pad from last year. “{draft}”",
            f"{draft} That paragraph belongs to the sample cabinet only. For the exhibition pair we agreed different terms. {binding}",
            f"Exhibition pair — {binding}\nFor comparison only, the touring edition — {draft}",
        )
    )


def offer(rng, key, price, failures, kind, short):
    features = rng.sample(FEATURES, 0 if short else rng.randint(4, 6))
    spec = [rng.randrange(2) for _ in features]
    body = [rng.choice(f[i].descriptions) for f, i in zip(features, spec, strict=True)]
    terms = []
    for idx, rule in enumerate(rng.sample(list(TERMS), len(TERMS))):
        term = TERMS[rule]
        binding, other = rng.choice(term.meets), rng.choice(term.misses)
        if rule in failures:
            binding, other = other, binding
        if idx < len(features):
            terms.append(provision(rng, binding, other, features[idx], spec[idx]))
        elif short:
            terms.append(binding)
        else:
            terms.append(amendment(rng, binding, other))
    if kind:
        title_scope = rng.randrange(len(features))
        other_kind = rng.choice([k for k in TITLE if k != kind])
        terms.append(
            provision(
                rng,
                rng.choice(TITLE[kind]),
                rng.choice(TITLE[other_kind]),
                features[title_scope],
                spec[title_scope],
            )
        )
    terms.append(
        rng.choice(
            (
                f"The whole engagement comes to {price * 2:,} credits for the pair.",
                f"Our fee for each cabinet is {price} credits, all charges included.",
                f"Commercial schedule | two identical units | combined charge {price * 2} credits",
                f"We quote {price:,} credits apiece for the entire engagement.",
            )
        )
    )
    rng.shuffle(terms)
    if short:
        return "\n".join([key, *terms])
    # A later proposal may have been accepted or declined. Put the decision
    # away from the schedules it qualifies, including the ownership clause.
    idx = rng.randrange(len(features))
    substitute = rng.choice(features[idx][1 - spec[idx]].descriptions)
    if rng.getrandbits(1):
        body[idx], substitute = substitute, body[idx]
        closing = rng.choice(
            (
                "Signed after the site visit — the following change replaces the corresponding detail on the drawing. All schedules follow the revised specification.",
                "Postscript from the registrar, countersigned by the workshop. We adopted the following substitution for both cabinets, with the applicable terms changing accordingly.",
                "Final correction to the file. The parties have initialled this departure from the original specification for both units. It governs wherever the descriptions differ.",
            )
        )
    else:
        closing = rng.choice(
            (
                "Enclosed for the record is a proposed change. The trustees declined it and both parties retained the original specification in full.",
                "A late pencil note on the drawing reads as follows. It concerns a future exhibition only and leaves the present order untouched.",
                "The minutes quote a request to amend the specifications for both units. It was withdrawn before signature and has no effect on this quotation.",
            )
        )
    opening, divider = rng.choice(
        (
            (
                "Dear registrar, these are the particulars of the pair we have priced.",
                "Our commercial terms follow.",
            ),
            (
                "Extract from the approved drawings and site survey",
                "Contract schedule with marginal notes",
            ),
            (
                "Exhibition committee — final selection for both cabinets",
                "Record of negotiations and agreed exceptions",
            ),
            (
                "Workshop file / construction and location as ordered",
                "Enclosures to the signed quotation",
            ),
        )
    )
    return "\n".join([key, opening, *body, divider, *terms, closing, substitute])
