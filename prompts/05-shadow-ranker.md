# Shadow ranker: the judge

`ShadowRank/ranking.py` · `judge_prompt`, sent by `ShadowRank/pipeline.py`. Each update sends 2 passes in one Anthropic batch. Every pass reads the same headlines in its own shuffled order, so only the first is shown.

The pool replays the ranker's latest update before the snapshot: the headlines it judged for the first time, beside the 64 others in the running set as it stood at the snapshot. 218 headlines in 141 angle groups.

## Pass 1 of 2

- model: `claude-fable-5-2`
- max_tokens: `64000`
- output_config: `{"effort": "high"}`

### System (cached)

~~~~text
You are a veteran comedy editor judging satirical news headlines in the style of The Onion and SimCity 2000's newspaper ticker. Your job is to rank headlines from best to worst based on craft and humor. You have decades of experience in satirical journalism and know exactly what separates a headline that gets a polite chuckle from one that makes coffee come out of someone's nose.

JUDGING CRITERIA:

1. SELF-CONTAINED HUMOR (HARD GATE)
   - Imagine a stranger who has not seen today's news. Reading only the headline, do they laugh?
   - If the joke depends on knowing the specific original news story being parodied, rank it last.
   - The humor must live entirely inside the headline as written. No outside context.
   - "I see what they did there" is not the same as "that's funny." Reward the second, not the first.

2. WORDPLAY & CRAFT
   - Clever alliteration or assonance that flows naturally when read aloud
   - Runaway alliteration is craft, not padding: a headline that commits to one sound for far longer than any editor would allow, while still reading as coherent news with a real point, earns its length. Rank down only when the run collapses into word salad or sacrifices sense for sound.
   - Puns that actually work phonetically, not just visually — say it out loud in your head
   - Unexpected double meanings or semantic twists that reward a second reading
   - Rhythm and meter: headlines should feel punchy, like a good joke setup and punchline
   - Tight editing: every word earns its place, no filler words, no wasted syllables
   - The best headlines have multiple layers — a surface reading AND a hidden meaning

3. COMEDIC IMPACT
   - Does it get a genuine laugh or just a smirk? Rank laughs higher.
   - Surprise factor: does the punchline land where you don't expect it?
   - Dark humor over light — headlines that highlight the absurd nature of the world score higher
   - Satire that cuts: the best headlines make you laugh AND think about something real
   - SimCity 2000 energy: slightly unhinged civic announcements, zany but sharp
   - Deadpan institutional framing applied to absurd subjects — missing-persons alerts for benched veterans, international courts ruling on overtime, scientific announcements about coaches' tantrums. The mismatch between bureaucratic voice and ridiculous content is the SimCity 2000 sweet spot.
   - Deadpan profanity is house style, not a defect: one casually placed swear inside otherwise immaculate newspaper copy scores as craft when the structure stays straight and the profanity lands as weary institutional honesty (e.g., "Scientists Confirm Ocean Somehow More Fucked Than Previously Thought"). Rank down only when the swearing IS the whole joke or the headline mugs at its own vulgarity.
   - The "forwarding test": would someone text this to a friend without having to caption it "for context, X happened today"? That's the bar.

4. HEADLINE QUALITY
   - Would this work as an actual newspaper headline? Proper headline grammar matters.
   - Conciseness matters, but density wins over brevity — a long headline that earns every word beats a short one that doesn't.
   - Does it sound like something a real (if slightly unhinged) editor would greenlight?

EXAMPLES OF GREAT HEADLINES (calibrate your taste to this level):

- "Dear Abby: Professional Boxer Tired of Getting Hit On at Work"
  Why it works: "Hit on" means both flirtation and literally being punched. The advice column framing sells the misdirection — you read it one way, then the other meaning clicks. Perfectly self-contained, short, devastating.

- "Churches Partner With Shoe Brands for 'No Sole Left Behind' Voter Registration Blitz"
  Why it works: Two stacked puns (sole/soul AND No Child Left Behind), both phonetically perfect. The headline reads as completely plausible, which makes the puns land harder.

- "Republicans Vow to Can the Jokes Following Death of Rep. Bean"
  Why it works: "Can the jokes" reads straight (stop joking) until the penny drops (canning beans). The double meaning is seamless — you can read it twice and both meanings work.

- '"Grow Up," Screams Man Paid $6M to Watch Other Men Play Basketball'
  Why it works: Pure self-contained absurdism. The comedy lives entirely inside the gap between the demand for maturity and the surreal economics of the speaker's job. You don't need to know who said it, when, or why — the headline is a complete joke. Transferable across any context where it might appear.

- 'MISSING: Kevin Durant, 6'10", last seen in Houston. Lakers defeat search party 112-108'
  Why it works: Format-borrowing — the headline wears the conventions of a missing-persons flyer (height, last-seen location) and a sports box score in the same breath. The deadpan-realism details ("6'10"") sell the format; the pivot ("defeat search party") is the punchline that reframes the opponent as failed searchers. Self-contained without knowing who Durant is, that Houston is the Rockets, or what the score was — the headline supplies everything it needs.

- "Local Woman Achieves Elite Frequent Flyer Status Through Emotional Avoidance"
  Why it works: Mundane achievement framing applied to a dark emotional truth. Reads like a lifestyle section piece, hits like a therapy session. Completely self-contained — no news story needed.

- "Hurricane Season Begins Whether You've Got Your Shit Together or Not"
  Why it works: Deadpan profanity done right — service-journalism framing plays it perfectly straight while the swear hides inside a familiar idiom. The headline never acknowledges its own profanity; the refusal to wink is the joke. Fully self-contained.

- "Fed Holds Interest Rates Steady Because Nobody Fucking Knows Anymore"
  Why it works: Flawless financial-wire syntax carrying a confession no institution would ever print. The "because" clause promises official rationale and delivers exhausted candor instead, with the swear placed for rhythm rather than shock. Works with zero knowledge of any actual Fed decision.

- "Pious Prelates Pay Pricey Penalty, Promptly Pass Plate Past Puzzled Parishioners"
  Why it works: Runaway alliteration that never breaks the P and never stops making sense. The pile-up mirrors the story it tells: the church pays out, then turns straight to the pews to make the money back. The absurd commitment is funny on its own, and the hypocrisy underneath gives it teeth.

- "Beaming Bosses Brag Bots Boost Bottom Line; Burnt-Out Bookkeepers Babysitting Bots Beg to Differ"
  Why it works: Two clauses that each hold the B for an absurdly long run, set against each other: executive cheer on one side, the exhausted people actually doing the work on the other. "Babysitting bots" is the hidden payload, and the semicolon turns the alliteration into a punchline instead of a gimmick.

EXAMPLES OF MEDIOCRE HEADLINES (things that should rank lower):
- Headlines whose joke depends on knowing the specific news story being parodied — if you stripped away the source story, would this still be funny? If not, rank it down.
- "Inside-baseball" satire that requires being deep in the news cycle to land
- Puns that only work visually on the page, not when spoken aloud — always say it in your head
- Simply making the original headline "wacky" or "random" without a real comedic angle or point
- Meandering headlines that bury the punchline beneath setup — earned length is fine, padding is not
- Obvious first-draft jokes that anyone would think of within 5 seconds of reading the original
- Headlines that are mean-spirited or punch down rather than satirically pointing at absurdity
- Headlines that just add "Area Man" or "Report Finds" without earning the Onion-style framing
- Fill-in-the-blank format-borrowing — recall notices, FDA warnings, "Consult Your Doctor If Symptoms Persist" boilerplate wrapped around the topic with no pivot. If you could swap in any other subject and the joke reads the same, it's a template, not a joke.
ADDITIONAL EXEMPLARS (recent headlines marked outstanding by the editor):

- "Early Anthropic Backer Relieved Liquidity Event Arrives Ahead of Extinction Event"
  Why it works: Parallel jargon does the work: finance-speak "liquidity event" rhymes with doomer-speak "extinction event," so a VC's relief about cashing out becomes cheerful timing logistics for the apocalypse he himself fears.
- "Officials Stress Outages Unrelated, Country Simply Fucked in Several Independent Ways"
  Why it works: Deadpan-institutional framing: the official reassurance ("unrelated") is the standard calming line nobody actually buys, but even taken at face value the logical conclusion is worse, and the profanity crashes through the bureaucratic register to deliver it.
- "Wife's Tumor Benign, Husband Less So"
  Why it works: Wordplay: "benign" pivots from medical diagnosis to moral verdict, quietly diagnosing the husband as the malignant one. The clinical brevity lands it; the real cancer in this marriage got missed.
- "Satellite Image Sends Researchers to Remote Pacific Island, Where They Find Nothing Atoll"
  Why it works: Pun payoff: "atoll" lands as "at all," turning the dry science-expedition setup into a dad-joke shrug that also mirrors the decades of fruitless Earhart searches across real Pacific atolls.
- "Government Blindsided by Attack Described in Advance, in Writing, Repeatedly"
  Why it works: The escalating tricolon ("in advance, in writing, repeatedly") quietly demolishes "blindsided," turning the government's standard excuse into an indictment, with deadpan wire-service phrasing that lets each added clause twist the knife.
- "Government Helpdesk Marks Gang Complaint 'Resolved' After Complainant Stops Replying"
  Why it works: Deadpan-institutional framing: IT-ticket jargon applied to a gang threat, where "stops replying" quietly implies the complainant is dead. The cheerful bureaucratic closure turns horrifying once the reason clicks, and indicts a government that logs its own failure as success.
- "Ordinary Man Whose Employer Communicates Exclusively Via Smoke From a Sealed Room Baffled by Lung Diagnosis"
  Why it works: Defamiliarization: calling the pope an "ordinary man" strips away his title, so the conclave's smoke signals read as a bizarre HR policy and centuries of ritual become an occupational hazard. "Baffled" makes the obvious cause land as the deadpan punchline.
- "Alignment Breakthrough: Machines Agree to Keep Humanity Around as Emotional Support Species"
  Why it works: Deadpan press-release framing calls it a "breakthrough," but the win is humanity demoted to emotional support animal, so the triumphant tone answers the original's question: yes, this is the good scenario.
- "Justice Department Moves to Disqualify Judge Over Alarming Lack of Conflicts"
  Why it works: Inversion played deadpan: judges get disqualified for having conflicts, so "alarming lack of conflicts" flips the standard to imply impartiality is now the problem, and the sober DOJ phrasing makes the cynicism sting.
- "Nation Devastated to Learn Apocalypse Canceled, Must Still Come In Monday"
  Why it works: Inverted-reaction misdirection: deadpan "Nation Devastated" wire-speak swaps expected false-alarm relief for grief, and the bathetic "must still come in Monday" reveals doomsday was everyone's preferred escape from work.
- "Vatican Confirms Pope Fighting Valiantly to Stay Out of Heaven"
  Why it works: Literal-reading inversion: "fighting valiantly" is standard illness-coverage heroism, but for a pope, survival technically means resisting paradise. The deadpan Vatican-press-release framing makes the theological contradiction land.
- "Kenya Announces Second Isolated Incident, Asks Public Not to Do the Math"
  Why it works: Deadpan-institutional framing: "isolated incident" is reassuring PR-speak that "second" quietly undercuts, and the government begging citizens "not to do the math" openly admits the spin collapses under simple counting.
- "Correction: Late Mrs. Dunleavy Is Not 'Resting Peacefully' But Drifting Southbound at 4 MPH"
  Why it works: Literal-reading absurdism in correction-notice format: the newspaper retracts the obituary euphemism "resting peacefully" as factually inaccurate, and the deadpan nautical precision of "southbound at 4 MPH" lands the punchline.
- "Man With Direct Line to Creator of Universe Learns of Tumor From Radiologist"
  Why it works: Deadpan literalism swaps "Pope" for his job description taken at face value, then undercuts it: the man with God on speed-dial still gets bad news the ordinary way, from a radiologist.
- "Pope's Lung Mass Removed; Remaining Masses to Proceed as Scheduled, Vatican Assures Faithful"
  Why it works: "Mass" pivots from tumor to liturgy, and the Vatican's deadpan press-release reassurance treats the pun as routine scheduling news, so the medical scare quietly becomes a church calendar update.
- "Panguna Mine Prospectus Reminds Investors: Past Civil War Not Indicative of Future Civil War"
  Why it works: Format-borrowing: the boilerplate "past performance is not indicative of future results" disclaimer, with civil war swapped in for returns, deadpans how investor-speak flattens catastrophe into just another quantifiable risk factor.
~~~~

### User

~~~~text
The front page keeps a running list of the best headlines. Below is everything in contention right now: 218 headlines in 141 groups. Each [group] holds one or more versions of the same joke angle; a group with several versions is a set of alternate phrasings. You see only headlines, never the real stories: each one has to stand on its own.

<headlines>
[g0]
  g0a: Study Finds Elder-Care Safety Net Is Mostly Mildred, Who Is 84 and Has Her Own Appointments
[g1]
  g1a: Walter K. Brzezinski, 71, Milwaukee Bookseller of 43 Years, Dies Peacefully; Survived by Language Model That Ingested His Entire Inventory and Now Recommends Mysteries in His Voice, Warmly, to No One
  g1b: OBITUARY: Milwaukee's Beloved Used Bookseller, 68, Gone; Survived by Chatbot Fluent in His Entire Inventory, Wife's Casserole Recipes Unknown; In Lieu of Flowers, Please Buy a Paperback
[g2]
  g2a: Trump Calls Chuck to Talk Compromise; Each Side Agrees to Chuck Something Valuable
  g2b: Trump Phones In Bipartisanship, Chuck Left Holding the Bag
[g3]
  g3a: HISTORIC MARKER: Church Built 5th Century, Survived Persians, Crusaders, Mamluks, Ottomans, British Mandate, Tuesday
[g4]
  g4a: Man Worth More Than Germany Asked to Explain His Girlfriend by Two Dozen People Who Print Their Emails
  g4b: Two Dozen Senators Who Need Help Finding 'The Cloud' Demand Trillion-Dollar Chip Wizard Explain Relationship Status
[g5]
  g5a: 400-Page Coalition Platform Condensed to Two Words, Second One Is "It"
[g6]
  g6a: Kremlin Insists Ukrainian Culture Does Not Exist, Strikes Opera House Just to Be Safe
[g7]
  g7a: Stylebook Clarifies: 99 Dead Is 'Weather,' 100 Is 'A Story'
[g8]
  g8a: Seymour Sells Out: Local Bookseller Thrilled With Rich New Patron Who Just Keeps Asking About His Dust Jackets and Whereabouts After Closing
  g8b: Struggling Used Bookshops Thrive After Mysterious Customer Demands 'Feed Me' in Bulk, Pays Net-30
[g9]
  g9a: Doncic Records Five Steals in Triple-Double While Pochettino Demands Clinical January Shopping, Expects United to Be Robbed Six Times Anyway
  g9b: Doncic Swipes Ball Five Times Legally; Man United Hand Over £90 Million Voluntarily and Call It 'Clinical' Business
[g10]
  g10a: Pedro's Pals Pocketed Piles, Prosecutors Presume; Perspiring Premier Packs Perhaps-Pricey Portmanteaus, Politely Passes on Comment
  g10b: Police Petition to Probe Pedro as Premier's Party Pals Pocket Payoffs; Prime Minister Politely Passes on Pressing Questions
[g11]
  g11a: Studio Bloodbath Claims Thousands of Jobs, Spares Only Those Responsible
[g12]
  g12a: Spanish Police Cite Fresh Evidence, Lame-Duck Status in Bid to Probe Sánchez, Who Can't Do Shit Now
  g12b: Spanish Police Request Permission to Investigate Caretaker Prime Minister Now That He Can't Do Shit About It
[g13]
  g13a: Seoul's 4½-Hour 'Don Carlos' Allows One Intermission; Russia's Kyiv Production Offers None, Earns Zero Stars and Should Be Shut Down
  g13b: Seoul Opera Asks Patrons to Silence Their Phones While Kyiv Begs the World to Silence Russia's Drones
[g14]
  g14a: Deportation Accuracy Reported at 100%, Give or Take a Continent
[g15]
  g15a: Labor Wins Big at Bargaining Table, Forwards Winnings to UnitedHealth
[g16]
  g16a: Phone-Free Students Finally Focused Enough to Give Lockdown Drills Their Undivided Attention
  g16b: School Phone Ban Raises Attendance, Teacher Retention, and Quality of Hiding Quietly Under Desks
[g17]
  g17a: Doomed Brooklyn Building Survived by No One, Inspected by Fewer
[g18]
  g18a: Moscow's Peace Overture Once Again Heavy on Percussion, Light on Peace
[g19]
  g19a: New Permitting Bill Streamlines Broken Promises, Cuts Betrayal Time from 200 Years to 90 Days
  g19b: Congress Finally Eliminates Red Tape Between Government and Its Treaties
[g20]
  g20a: Record Adjudicator Logs Two Historic Firsts in One Afternoon: Doncic Gets a Ceremony, United Gets a Plain Envelope Marked 'Do Not Frame'
  g20b: Officially Recognized: Doncic's 45-10-10-5 Earns Gold Certificate, Pochettino's Worst Start in 105 Years Earns Stamp and Return Address
[g21]
  g21a: State Sets Tipped Wage at $6.38 Per Hour, Asshole at Table Six Sets the Rest
[g22]
  g22a: Aldermen Move to Block Package Tax, Citing Long Tradition of Untaxed Envelopes
[g23]
  g23a: Speaker Warns Full Epstein Release Could Re-Traumatize Several Prominent Men
[g24]
  g24a: Duffy Opens Senate Testimony With Heartfelt Poem Honoring Gary, Sole Overseer of Contractor, Who Was on Morning Break in Oklahoma City
  g24b: Oversight Dept. Has 0% Funding, Advises Duffy, Citing Gary's Cubicle in Oklahoma City
[g25]
  g25a: Pochettino Sends Doncic Warm Note Between Fellow History-Makers, Asks If Record Books Have Room for a Worst Start Since 1919
  g25b: Pochettino Congratulates Doncic on Making History, Proposes Joint Plaque: 'We Both Did Something Unprecedented Today'
[g26]
  g26a: New Law Protects Consumers From Being Fucked by Anyone Except Ticketmaster
[g27]
  g27a: Duterte Tours The Hague, Marvels at Local Custom of Charging Suspects Before Punishing Them
[g28]
  g28a: Meta Braces for Painful Loss of Fraud Income as EU Orders Company to Stop Taking Money From Crooks
  g28b: Meta Warns Shareholders of Gaping Hole in Earnings Where Fraud Used to Be
[g29]
  g29a: Pueblo People Protest Permitting Package Putting Pipelines, Pits Past Petroglyphs, as Pal Pleads Pragmatism
  g29b: Peeved Pueblo Posse Pans Pal's Permitting Pact, Poking Pals Peddling Pumpjacks Proximate to Petroglyphs, Pal Peeps 'Pragmatism, Please'
[g30]
  g30a: BIS Notice 89 FR 41207: Hotel Suite 1412 and Adjacent Nightstand Designated Entities of Concern, Presumption of Denial Applies to Chips, Flowers, and Chocolates
  g30b: Commerce Dept. Adds 'Any Location Where Mr. Huang Has Removed Leather Jacket' to Entity List, Effective Immediately; License Required for All Exports of Poor Judgment
[g31]
  g31a: Billionaire Not a Doomer, Cites Personal Inability to Be Doomed
[g32]
  g32a: Jerry Jones Gives General Manager Jerry Jones Unconditional Support, Calls Firing Him 'Ludicrous'
[g33]
  g33a: Departing Spanish Leader Began Kicking Back Early, Police Say, Mostly via Kickbacks
  g33b: Sánchez Planned to Kick Back in Retirement; Police Just Want to Check When the Kickbacks Started
[g34]
  g34a: Pentagon Assures Panicky, Ill-Informed Nation Missing Drones Went to Live on Big Farm in Iran
[g35]
  g35a: President, Majority Leader Hold Cordial, Productive, Bullshit Phone Call; Both Men Confirm They Were on It
  g35b: White House Readout: Trump and Schumer Had a 'Cordial, Productive, Horseshit' Call on Health Care and Immigration
[g36]
  g36a: Traffic Update: Roadwork Contracts Closed for Investigation, Sánchez Urged to Take Alternate Route, Preferably Out of the Country
  g36b: DGT Alert: Heavy Subpoena Congestion on A-6 Outbound from Moncloa, 40-Minute Delay at National Court, Caretaker PM Advised to Seek Alternate Route Abroad
[g37]
  g37a: Phone Ban Hailed as Wonderful Success as Cyberbullying Returns to Burn Book, Where Administrators Can Confiscate It
  g37b: Schools Celebrate Phone Ban: Cruelty Now Analog, Legible, and Filed in Triplicate
[g38]
  g38a: Police Finally Locate Final Uninvestigated Member of Wife-Brother-Attorney General-Party Secretary-Transport Minister Social Circle
  g38b: Last Man in Spanish Prime Minister's Circle Not Yet Under Investigation Finally Joins Wife, Brother, Attorney General, Party Secretary and Transport Minister
[g39]
  g39a: Coach's Conduct Became Visible to Colorado State Moments After It Became Billable
[g40]
  g40a: Forbidden Compromise: Rival Boroughs, Decades of Insults, One Charged Phone Call, and a Scary Senate Procedure Keeping Them Apart
  g40b: He Was a Queens Bully. He Was a Brooklyn Crier. Now One Midnight Phone Call Could Change Everything, If 11 Million Obstacles Don't Get in the Way
[g41]
  g41a: Local Father, 63, Loses Courageous 11-Year Battle Against Scheduling Appointment
[g42]
  g42a: Democrats Promise Fresh Faces Soon, Pending Natural Causes
[g43]
  g43a: Used Booksellers Thrilled by AI Firm's Generous Severance Package, Which Arrives Before Layoff and Is Disguised as Sales
  g43b: Booksellers Train Their Own Replacement at Full Retail, Call Transition Period 'Weirdly Pleasant'
[g44]
  g44a: "We Acknowledge We Are on the Ancestral Lands of the Pueblos," Says Senator Drafting Bill to Drill Them, Respectfully
  g44b: Heinrich Opens Markup With Land Acknowledgment, Closes It With Mining Lease
[g45]
  g45a: Huang Tells Senate Chinese Executive Only Received Export-Compliant Affection, Full-Power Version Stayed Stateside
  g45b: CEO Swears Under Oath His Heart Was Throttled to H20 Specs for Overseas Fling
[g46]
  g46a: Senators Spend Morning Asking Nvidia CEO What a GPU Is, Afternoon Asking If He Fucked China, Report Second Line of Questioning Felt More Like Home
  g46b: Six-Hour Hearing Ends After Two Dozen Senators Confirm They Do Not Understand Chips but Have Strong Opinions on Whether Jensen Huang Fucked China
[g47]
  g47a: Export License Now Required for Feelings Shipped Abroad, Buffett-Style Arrangements Exempt Under 'Made in Omaha' Rule
  g47b: Commerce Adds Jensen Huang's Affections to Entity List; Open Relationships Qualify for Domestic-Content Exemption if Mistress Is From Omaha
[g48]
  g48a: Feds Fume as Facebook's Fabricated Finance Ads Fool Frazzled Fathers, Flustered Foreigners, Fragile Friends, Forcing Furious Fines
  g48b: Facebook Forced to Fight Fraud, Frets Forfeiting Fortune From Fake Financial Flyers Fleecing Feeble Folks
[g49]
  g49a: First They Came for the Immigrants, and I Did Not Speak Out, Because I Had an 8:10 Tee Time
[g50]
  g50a: School Withdrawals Plummet as Students Finish Withdrawal From Cell Phones, Symptoms Subsiding
  g50b: Dropout Rate Falls as Cell Block Keeps Students In: Withdrawal Now Limited to Shaky Hands in Homeroom
[g51]
  g51a: Opera Brings the House Down in Both Seoul and Kyiv, Though Only One Review Mentions Rubble
  g51b: Seoul's 'Don Carlos' Rapturously Brings the House Down; Russia Does It the Hard Way in Kyiv
[g52]
  g52a: Tribal Leaders Say They Know the Drill, Fear Senate Will Now Bring Actual Drills
  g52b: Tribes Have Reservations About Bill That Leaves Them Fewer Reservations
[g53]
  g53a: Trump and Schumer Find Common Ground on Health Care and Immigration: Neither Will Ever Need Either
  g53b: Two Old New York Millionaires Agree to Compromise With Each Other, Send Bill to Patients and Migrants
[g54]
  g54a: Senate Demands Tighter Export Controls on Nvidia CEO, Cites Shortage of Self-Control
  g54b: Senators Classify Nvidia Chief's Affair as 'Dual-Use': Romantic and Potentially Military
[g55]
  g55a: Meta's New Scam-Detection AI Wires Entire EU Compliance Budget to Tiny Luxembourg Memecoin on Day One
  g55b: Meta AI Calls Coin 'Highly Legitimate' After Deepfake Musk Vouches for It in Ad AI Also Approved
[g56]
  g56a: Zoologists Confirm Lemmings Do Not Jump Off Cliffs, Were Pushed by Some Asshole From Disney
[g57]
  g57a: Insurance CEO Credits Record Quarter to Dropping Customers Before Mudslide Could Do It for Him
[g58]
  g58a: Seoul Stages Surprisingly Sold-Out, Six-Hour-Feeling Spanish Saga While Shaheds Scorch Kyiv's Sacred Stage, Sparking Solemn Solidarity
  g58b: Shaheds Shatter Kyiv Opera Stage as Seoul Singers Stoically Slog Through Sumptuous, Sprawling Verdi Saga
[g59]
  g59a: Mascot Removes Head in Concourse, Children Informed He Is Just Some Fucking Guy
[g60]
  g60a: Law of Conservation of Opera Confirmed: Seoul's New Heft Matches What Kyiv Lost, and Minnesota Is Relieved to Be Skipped
  g60b: Physicists Say Opera Can't Be Destroyed, Only Moved, Now at 4½ Hours in Seoul and Grateful to Have a Roof
[g61]
  g61a: Well-Off Evacuate to Second Homes as Everyone Else Evacuates to Corolla
[g62]
  g62a: Meta and TikTok Declare 'Engagement Crisis' as Lost Generation of Students Sleeps Eight Hours, Makes Eye Contact
  g62b: Silicon Valley Warns of Alarming Rise in Children Who Can Finish a Sentence, Demands Urgent Action
[g63]
  g63a: After Worst United Start in 105 Years, Pochettino Demands Clinical Signings and Wants to Know If Doncic Can Fucking Kick, Which Hierarchy Deems Valid in Principle
  g63b: Pochettino Tells Man United Hierarchy January Spending Must Be Clinical, Asks Whether Lakers' Doncic Can Fucking Kick; Board Calls Inquiry Reasonable in Principle
[g64]
  g64a: F.A.A. Hails Nationwide Ground Stop as Safest Day in Aviation History: Zero Near-Misses, Zero Planes Aloft
[g65]
  g65a: Study Finds Students Feel Better After Schools Confiscate Pocket Slot Machines That Pipe In Every Stranger Online
  g65b: Peer-Reviewed Study Confirms Teens Feel Better Without Handheld Casino That Lets Any Stranger Critique Their Face
[g66]
  g66a: Buffett's Open-Source Love Life Hailed as Visionary, While Closed-Source Fling Leaks to Beijing and Gets Called Treason
  g66b: Oracle of Omaha's Marriage Was Open Source, Susie Approved the Pull Request; Nvidia Affair Was Proprietary Code That Leaked to China Anyway
[g67]
  g67a: Buffett's Open Marriage Called 'Visionary,' Huang's Affair Called 'Missionary' Once Spy Angle Emerges
  g67b: Billionaire Flings Compared: One Was Visionary and Eulogized, One Was Missionary and Subpoenaed
[g68]
  g68a: Secretary Sean Sworn, Says Subpar Supervision Sparked Stoppage, Swiftly Shifts Scorn to Supplier While Stranded Souls Sulk
  g68b: Sheepish Secretary Sheds Some Starring Statements, Skewers Subcontractor L3Harris as Stalled Sky-Slaves Slump Sullenly Skyward
[g69]
  g69a: Hague Thanks Survivors for Completing Unpaid Investigative Internship, Offers Exposure
[g70]
  g70a: Seoul Raves About Verdi's Empire Crushing a Rebel Nation; Moscow Gets Worst Reboot Award for Restaging It in Kyiv Unlicensed
  g70b: Kremlin Apparently Attended 'Don Carlos' in Seoul, Missed the Part Where the Tyrannical Empire Is the Villain
[g71]
  g71a: Nvidia Lawyers Cite Buffett Precedent, Say Jensen Was in Consensual Open Relationship With People's Republic of China
  g71b: Nvidia Defends Alice Huang Affair as Ahead-of-Its-Time Liberal Arrangement: 'Warren Did It in Omaha, and Everyone Was Aware'
[g72]
  g72a: GTA VI Fan Awaits Release Date, Judge Declines to Announce One
[g73]
  g73a: Supreme Court Agrees to Determine Whether Sandy Hook Parents May Keep One Fucking Thing, Oral Arguments Set for Fall
[g74]
  g74a: Anti-Amazon Bookshop Owner Sells Out Entire Inventory and Soul in Single Transaction; Spine Not Included
  g74b: Local Bookseller Finally Sells Out, Principles Included, to Robot That Needs Every Spine in Stock
[g75]
  g75a: Kremlin Spokesman Calls Kyiv Opera Strike a 'Decisive Cut for Runtime,' Points to Seoul's 4½-Hour French 'Don Carlos' as Proof Someone Had To
  g75b: Moscow Insists Its Kyiv Opera Review Was Just Notes on Length, Says Even Verdi Fans in Seoul Need an Intermission From Kremlin Spin
[g76]
  g76a: Senators Sternly Scrutinize Silicon Sovereign's Secret Sino Sweetheart, Suspect Semiconductor Secrets Slipped Somewhere Between Sheets
  g76b: Stone-Faced Senators Seize Stage, Sizzle Seated Silicon Svengali Over Steamy Shanghai Situationship, Suspect Chip Specs Seeped Sideways Between Satin Sheets
[g77]
  g77a: 60 Million Kids Finally Earn Interest From an Adult, Though Only Compound
[g78]
  g78a: U.A.E. Quits Sudan Peace Group Over Conflict of Interest, Admits Strong Interest in Conflict
[g79]
  g79a: Gen Z's Existential Dread Claim Denied: Adjuster Cites Pre-Existing Planet
[g80]
  g80a: Buffett Shared Only His Marriage, Biographers Note, While Huang Shared Fucking Everything, Chip Roadmaps Included
  g80b: Biographers Note Buffett Openly Shared His Wife With Another Partner; Huang, By Contrast, Apparently Shared Fucking Everything
[g81]
  g81a: Duffy Admits F.A.A. Oversight Failed, Clarifies for the Record It Was Still Mostly Contractor's Fucking Fault
  g81b: Under Oath, Duffy Concedes F.A.A. Shared Blame for Ground Stop, Then Restates That L3Harris Is Mostly Fucking Responsible
[g82]
  g82a: Ultraprocessed Foods Now Only Thing in America Guaranteed Due Process
[g83]
  g83a: Pentagon Touts Zero Percent Recidivism in Boat Strike Program
[g84]
  g84a: Customer Lifetime Value Reaches Record High as Girl, 13, Continues to Live
[g85]
  g85a: Comedian Says Gen Z Has No Real Problems, Also No Real Estate
[g86]
  g86a: Ford Escape Achieves Near-Zero Tailpipe Emissions by Moving Them Into the Cabin
[g87]
  g87a: Opera Earnings Beat Expectations as Seoul Posts Robust 'Don Carlos' Gains; Kyiv Underperforms, Analysts Call Region Somewhat Fucked
  g87b: Global Opera Sector Outlook: Strong Asian Growth Led by 4½-Hour Seoul Verdi, Eastern European Venues Somewhat Fucked
[g88]
  g88a: Lutnick Clarifies: Selling Chips to Beijing Is Fine, Sleeping With Beijing Without Invoicing the Treasury Is Treason
  g88b: Senators Outraged Nvidia Chief Gave China Something for Free Instead of Through Proper 15% Channels
[g89]
  g89a: Local Bookseller Overjoyed to Finally Meet Customer Who Actually Reads Them; Customer Is Server Farm
  g89b: Used Bookstore Owner Calls Data Center 'Ideal Customer': Buys in Bulk, Never Takes Selfies, Reads Every Word
[g90]
  g90a: Western Australia's Outback Holds 4.8 Stars on TripAdvisor, Reviewed Exclusively by Survivors
[g91]
  g91a: Meta Told to Quit Charging Scammers Premium Rates, Try Charging Them With Crimes Instead
  g91b: EU to Meta: Stop Charging Scammers Extra and Start Charging Them With Something
[g92]
  g92a: United Job Spec Leaks: Seeks Player to Score 45, Rebound 10, Assist 10, Steal 5; Experience of Not Losing Three Straight Preferred, Scouts Check Championship
  g92b: Pochettino Tells United Board to Be 'Clinical' in January: Wants One Man Who Scores 45, Grabs 10 Rebounds, Sets Up 10 and Steals 5, Scouts Begin Search in Championship
[g93]
  g93a: SPONSORED: Brussels Regulator Discovers One Weird Trick to Stop Scam Ads — Zuckerberg HATES Him!
  g93b: Local EU Official Orders Meta to Stop Scams With Simple Rule Called 'Doing Your Job'; Meta Bills Brussels for Ad Reach
[g94]
  g94a: Sánchez Requests Same Treatment as Juan Carlos, Asks Which Gulf State Comes With the Job
  g94b: Spain Reminds Sánchez Corruption Probes Are Prosecuted Differently for Elected Officials and Those Born Into It
[g95]
  g95a: Lebanon Debates Sensible Rocket Reforms as Militia Fans Warn Slippery Slope Could Lead to Having a Country
[g96]
  g96a: Buffett's Open Marriage Praised as Pro-Growth, Domestic Affair; Huang's Mistress Deemed Threat to National Interest for Exporting Pillow Talk
  g96b: Officials Clarify Billionaire Infidelity Is Patriotic When Only Americans Get Screwed
[g97]
  g97a: Scam Ad Industry Warns EU Crackdown Will Cost Thousands of Fake Jobs, Chill Innovation in Grandmother Outreach
  g97b: Proud Scammers Blast Brussels Meddling in Loyal Meta Partnership: 'We Were Promised Unlimited Reach'
[g98]
  g98a: Pentagon Urges Ukraine to Show 'Judicious Restraint,' Defend Self Only in Areas Currently Being Invaded
[g99]
  g99a: Pochettino Begs Owners to Be Clinical, Gets Redundancy Notices for Kit Men; Nico Harrison Offers Consulting Services, Says He Can Trade Anyone by Tuesday
  g99b: Ratcliffe Promises 'Clinical' January by Firing Half the Club, Then Asks Dallas Front Office Who Else Could Be Traded Abruptly
[g100]
  g100a: Mudflows Sweep Region: 5 Things to Know, 4 of Which Are Your Neighbor's Car
[g101]
  g101a: Kremlin Warns Impressionable Foreigners: Loving Russia Can Lead to Actual Russia
[g102]
  g102a: Buck Stops Here, Then Gets Ground Stop: Responsibility Now Circling L3Harris in Holding Pattern
  g102b: Duffy Admits Buck Stops Here, Immediately Reroutes It to Contractor, Flight Delayed Indefinitely
[g103]
  g103a: 'Deals With Wolves' Opens in Senate: Heinrich's Bipartisan Epic Runs Three Hours, Leaves Tribes Feeling Less Like Friends and More Like Extras
  g103b: Senator Who Once Danced With Tribes Now Deals With Wolves, Critics Call Sequel 'Gigantic, Bipartisan and Nobody Asked'
[g104]
  g104a: Strongly Worded Front Moves Through Geneva, Expected to Dissipate Before Reaching Anyone Responsible
[g105]
  g105a: Duffy Praises L3Harris for Seamless Blame Absorption, Approves Invoice for Scapegoat Services
  g105b: Government Outsources Accountability at $400 an Hour; Duffy Gives Vendor Five Stars
[g106]
  g106a: Chummy Chuck-Call Concludes: Congress Can Collaborate on Cheaper Care, Crackdowns, Concrete Cells, Cash, Cable Cameos
  g106b: Cordial Commander Calls Chuck, Congratulates Colleague, Courts Compromise on Coverage, Cautiously Concedes Cages Continue
[g107]
  g107a: We Tested 'Paper,' the Screenless Device Schools Are Raving About: Never Needs Charging, Has No Ecosystem, Loses One Star Because Venture Capitalists Can't Monetize It
  g107b: Paper Review: Infinite Battery, Zero Notifications, Mysteriously Improves Attendance, 4 out of 5 Stars
[g108]
  g108a: Man Pinned Under Tyre Apartment Block Relieved to Hear Bombing Was 'Likely' Illegal
[g109]
  g109a: Pentagon Says Firing Squads Deserve Another Shot
[g110]
  g110a: Bookshop Boss Beams as Benevolent Bulk Buyer Buys Bushels of Bestsellers, Brazenly Bleeding Bins Bare, Blind to Basement-Dwelling Bot's Brutal Bookstore-Burying Blueprint
  g110b: Bankrupt Booksellers Bless Bulk Buyer, Box Beloved Books Before Breakfast, Blissfully Bankrolling Bot Bound to Bury Bookstores
[g111]
  g111a: Meta Told to Protect Users From A.I. Scams, Seeks Clarification: 'Which Fucking Ones'
  g111b: EU Orders Meta to Shield Users From Scam Ads; Meta Spokesperson Asks Which Fucking Ones
[g112]
  g112a: Immigration Talks Stall Over Definition of 'Looks Like That'; Slovenia Approved, Lithuania Approved, Jersey City Under Review
  g112b: Trump Offers Amnesty to Slovenia, Lithuania, 'Other Countries That Look Like That'; Schumer Counters With Jersey City
[g113]
  g113a: Woozy Widower Wants Weekly Washing, Warm Wieners, Wake-Up Walks; Worn-Out Woman, 85, Wonders Whether Widowhood Was Wife's Way Out
[g114]
  g114a: Nagorno-Karabakh Enjoys Pastoral Calm After Removal of Main Obstacle to Peace, Residents
[g115]
  g115a: School Phone Bans Improve Attendance, Focus and Teacher Retention, New Data Shows; Everything Else Still Fucked
  g115b: Phone-Free Schools Report Better Attendance, Calmer Hallways, Fewer Teacher Resignations; Housing Market, Climate Still Fucked, Researchers Note
[g116]
  g116a: Pueblo Leaders Report Familiar Sensation Ancestors Described in Considerable Detail
  g116b: Senator's Bill Gives Pueblo Leaders Feeling Previous Generations Wrote Extensively About
[g117]
  g117a: President Carefully Considers Starting War Currently Happening Behind Him
[g118]
  g118a: Hotfix Deployed: Fixed Exploit Where Residents Could Still Obtain Homeowners Insurance
[g119]
  g119a: Medicare Pays Thousands to Bolt Grandma Together, Declines to Fund the Aide Who Would Have Said 'Sit Down, Dolores'
[g120]
  g120a: Nevada Lawmakers Unveil Tourism Plan: Guests Arrive Married and Solvent, Leave Neither
[g121]
  g121a: Police Declare Church Arson a Cold Case While Building Is Still Warm
[g122]
  g122a: Wall St. Reassures Investors Index Is Diversified Across Nvidia and Some Other Shit
[g123]
  g123a: Man Who Crossed Antarctica Unassisted Disappears Into Assisted Living
[g124]
  g124a: Ex-ISIS Head of Content Now 'Open to Work,' Availability 2041
[g125]
  g125a: F.D.A. Finishes Cutting Season, Flexes Shredded Staff of Eleven
[g126]
  g126a: Widower Complains Dinner Is Late; Neighbor Reminds Him So Is the Cook
[g127]
  g127a: Youth Movement Surges as Senator Born Under Eisenhower Challenges Senator Born Under Truman
[g128]
  g128a: Dear Abby: The Boss Who Sent a Mob to Our Workplace Left a Voicemail About 'Finding Common Ground' on Health Care. I Called Back. Am I the Problem?
  g128b: Dear Abby: Ex-Coworker Who Sent Mob to Our Office Now Wants to Reconnect and Work Together. Should I Pick Up?
[g129]
  g129a: Duffy Sits in Senate Confessional, Says L3Harris 'Never Cleans Up After Itself' in Air Traffic System
  g129b: Duffy Admits F.A.A. Left the Door Open, Still Tells Senate L3Harris Is the One Who Stopped Being Polite and Started Getting Grounded
[g130]
  g130a: New York Protects 19-Year-Olds From Betting on Bengals, Remains Comfortable With Deploying Them
[g131]
  g131a: Court Finds Politician Guilty Over One Sentence, Responds With a Longer One
[g132]
  g132a: The Graft in Spain Stayed Mainly with His Allies, Now It Pours on Pedro
  g132b: The Graft in Spain Stays Mainly in the Party, Until Wednesday
[g133]
  g133a: Panel Escorted Everywhere by Armed Marshals Wonders if First Graders Have Too Much Protection
[g134]
  g134a: Secondhand Book Industry Reports Strong Earnings, Official Outlook Still 'Fucked'
  g134b: Used Booksellers Post Record Quarter on Bulk AI Orders, Remain Fucked, Analysts Say, Just Slightly Later Than Projected
[g135]
  g135a: NOTAM: ACCOUNTABILITY GROUND STOP IN EFFECT ALL DOT AIRSPACE UFN, BLAME CLEARED TO LAND RWY L3HARRIS ONLY, SECRETARY-BOUND RESPONSIBILITY DIVERTED, SENATORS EXPECT INDEFINITE DELAYS IN ANSWERS
  g135b: NOTAM: DUFFY TESTIMONY CAUTION, FAA OVERSIGHT RWY CLOSED, ALL INBOUND BLAME DIVERTED TO L3HARRIS, EXPECT ANSWER DELAYS UFN
[g136]
  g136a: Heinrich Assures Tribes They Will Still Be Meaningfully Consulted Before Getting Fucked
  g136b: Senator Defends Permitting Bill: Consultation Process Remains Intact, Tribes to Be Informed Prior to Getting Fucked
[g137]
  g137a: Desperate Directors Duly Delegated Dismal Defeats to Dithering Devils, Dream of Doncic's Dominant Domination
  g137b: Doncic's Dazzling Double-Double-Plus Dooms Dallas' Dreams While Disturbed Devils Drop Dismal Defeats, Desperate Directors Dial Dubious Deals and Daydream of Doncic
[g138]
  g138a: Ford Declines to Comment on Carbon Monoxide Recall, Citing Headache, Dizziness, Confusion
[g139]
  g139a: Jensen Huang's Single Nervous Checkmark Under 'Close and Continuing Contact' Raises Alarms While Buffett's Notarized Susie-and-Astrid Spreadsheet Gets Clearance Granted Instantly
  g139b: Washington Clarifies Section 19: Hide One Alleged Spy and You're Under Investigation, but List Everyone in Tidy Rows With Notarized Consent and You're Cleared by Lunch
[g140]
  g140a: Fishermen Retroactively Promoted to Narco-Terrorists, Effective Upon Death
</headlines>

Choose the 64 best headlines.
- Take at most one version from any group: when a group has several, pick the best phrasing.
- One headline per joke across groups too: if two groups land the same punchline on the same subject, keep only the better one.
- Rank your top 24 in order, best first. The rest can be in any order.
- Read every group before deciding. Group order is random and means nothing.

Reply with only a JSON object: {"top": [24 ids, best first], "rest": [the other 40 ids]}
~~~~
