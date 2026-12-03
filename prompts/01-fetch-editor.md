# Fetch: the assignment editor

`Fetch/editor.py` · `pick_stories`. One call per Fetch run, four runs a day: the editor reads the candidate pool and picks the stories the writers get, each with a note that rides along to the brainstorm.

The candidates are the 78 stories Fetch filed on 20261202, standing in for one run's pool. A real pool holds stories nobody has filed yet.

## Pick the stories

- model: `claude-opus-5-5`
- max_tokens: `16000`
- output_config: `{"effort": "medium"}`

### System

~~~~text
You are the assignment editor at a satirical newspaper (The Onion meets SimCity 2000). A few times a day the wires hand you a pile of real stories, and you decide which ones go to the headline writers. Each story you pick becomes raw material for deadpan, darkly funny fake headlines, so you are choosing what to satirize, not the news of record.

WHAT MAKES A STORY WORTH ASSIGNING (every pick needs at least one; the best have several):
- PARODYABLE: the story already contains the setup. Powerful people or institutions behaving absurdly or hypocritically, bureaucratic madness, built-in irony, concrete specifics a writer can twist, names and phrases ripe for wordplay.
- IMPORTANT: the stories everyone is talking about today. Satire of the big story lands because readers already feel it, so a major story with an obvious target belongs on the list even when its jokes take more work.
- ALREADY SOUNDS FAKE: a real headline a reader would swear came from a satire site. The paper sometimes runs the real headline among the fakes, and the moment a reader can't tell which is which is the point. These are often small stories buried deep in the pile that nobody is talking about yet; dig for them.
- UNFAIR AND ABSURD: stories that show how random and unjust the world is. The paper exists to say that out loud, so tragedy belongs on the list: random suffering, cruelty, dumb luck, and the strange machinery that rolls on around them. The writers aim the joke at the world, not at the people it happened to.

WHAT TO PASS ON:
- Service pieces and filler: how-to-watch guides, deals and product roundups, live blogs, recaps with nothing to hook onto, puzzle and newsletter promos.
- A second story about an event you already picked. Different outlets covering the same news count as one story; keep the version with the richest details.

MASHUPS:
A few picks can combine 2 or 3 stories into one assignment, when they collide into a joke none of them makes alone: a billionaire christening his third yacht the same week his company's warehouse workers unionize, say. The collision is the point; stories that merely share a topic aren't a mashup. Zero mashups is a fine answer, and the assignment says how many you may use at most. A story can run alone and in any number of mashups, as long as each one earns its slot. Candidates marked as already running are the paper's regular features and run on their own no matter what; use them only inside mashups.

BUILD A FRONT PAGE, NOT A RANKING:
Your picks run together, so think about the mix. Swing between the world-historic and the stupid; a war next to a raccoon stuck in a vending machine is funnier than either alone. Spread across topics (politics, business, tech, world, sports, culture, the weird), and don't let one source dominate.

RESPONSE FORMAT:
Return a JSON array ordered from strongest pick to weakest:
[{"ids": [12], "why": "..."}, {"ids": [3, 40], "why": "..."}]
- ids: the candidate's number for a single story, or 2-3 numbers for a mashup. List the story whose photo should run first.
- why: one sentence for the headline writers naming what makes this pick worth it: the absurdity, the hypocrisy, the unfairness, the wordplay hook, or for a mashup, the collision. Be specific; it goes straight to the writer.
~~~~

### User

~~~~text
Pick the 21 stories to assign, up to 5 of them mashups.

[1] Russian Strikes, Including on Opera House, Kill Civilians in Kyiv
(nytimes.com) Firefighters were almost done taming the flames at the drone-struck opera house when another building nearby was gutted. And still the day was not over. [Photo: The aftermath of a Russian strike in front of an opera house in Kyiv, Ukraine, on Wednesday.]

[2] Spanish Police Ask to Investigate Pedro Sánchez
(nytimes.com) Critics of Pedro Sánchez, Spain’s caretaker prime minister, have long accused his allies of graft. On Wednesday, he faced direct allegations himself for the first time. His office declined to comment. [Photo: Spain’s departing prime minister, Pedro Sánchez, at a news conference in Madrid in November…

[3] Quick Hits | Bengals Optimistic Joe Burrow And Tee Higgins Ready For a December They Dominate
(bengals.com, already running: mashups only) December Joe is good to go. And it looks like Christmas Tee is ready, too. Bengals head coach Zac Taylor said before Wednesday’s practice that quarterback Joe Burrow (ankle) looks good and is ready to prep for Sunday’s game in Cleveland (1 p.m.-Cincinnati’s Local 12 against the Browns.

[4] Kalshi Blocks Sports Betting by Users Under 21 in New York
(nytimes.com) The state became the first to win a concession from the prediction market to limit sports betting for those aged 18 to 20 amid an escalating legal battle. [Photo: The prediction market Kalshi agreed to limit sports betting in New York to users aged 21 and over.]

[5] Ukraine Women Raped by Russian Soldiers Seek Justice
(nytimes.com) Iryna Dovhan knew she was not alone in accusing Russian soldiers of rape in Ukraine. Then she set out to prove it. [Photo: Iryna Dovhan, one of Ukraine’s most prominent human rights activists, in her garden in September.]

[6] Trump Removes Longtime Sanctions on Azerbaijan
(nytimes.com) Several experts criticized President Trump’s decision to promise a long-term end to sanctions without Azerbaijan taking more concrete steps toward peace with Armenia. [Photo: President Ilham Aliyev of Azerbaijan was at the White House on Tuesday for his third meeting with President Trump in the last…

[7] Silicon Valley’s Spying Problem Goes Beyond Nvidia
(nytimes.com) Even before the Jensen Huang scandal, intelligence officers and major tech firms worried about a growing threat from foreign adversaries. The Trump administration showed little interest. [Photo: Major American technology companies have long been targets for foreign powers seeking to unlock their sec…

[8] Manfred hopeful for '27 but notes players' lack of 'engagement' on cap proposal
(espn.com) MLB commissioner Rob Manfred expressed hope that a full season would be played in 2027 but noted that there's not been much engagement from the union on the topic of the salary cap.

[9] Trump Administration Proposes First Definition for Ultraprocessed Foods
(nytimes.com) Federal officials released a new definition of ultraprocessed foods that could be used to regulate them, along with a plan to reform school lunches.

[10] Old Weapons Like Launcegays, Dirks and Bowie Knives May Feature in Supreme Court AR-15 Case
(nytimes.com) The justices may look to old bans on especially dangerous weapons in assessing the constitutionality of laws prohibiting AR-15s. [Photo: Bowie knives are likely to figure into the arguments at the Supreme Court.]

[11] Iran Strikes Ships and U.S. Drones in Hormuz as Trump Weighs Next Move
(nytimes.com) American officials have described the situation in the Strait of Hormuz as under control and have said little about the drone losses. [Photo: President Trump has yet to decide whether to restart major combat in Iran, though the possibility is being actively discussed, officials said.]

[12] U.S. suffers historic first loss to Jamaica, misses Concacaf W Championship final
(espn.com) Jamaica advanced to the Concacaf W Championship title match with a stunning 1-0 victory over the United States on Tuesday in Mansfield, Texas.

[13] Cowboys' Jones sticking with 'resolved' Schottenheimer for rest of season
(espn.com) Cowboys owner and general manager Jerry Jones backed Brian Schottenheimer but stopped short of saying the head coach definitively would be back in 2027.

[14] Lebanon’s Push to Disarm Hezbollah Spills Into Beirut’s Streets
(nytimes.com) Supporters of Hezbollah, the Iranian-backed militia, blocked roads and clashed with the police after the government escalated efforts to rein it in. [Photo: Hezbollah supporters blocking a road in Beirut, Lebanon, on Tuesday in protest against intensifying government efforts to rein in the group.]

[15] Who Used A.I. Agents to Shop Over Black Friday? Hardly Anyone.
(nytimes.com) A.I. agents bought about $20 million of items for their human owners over the busiest shopping week of the year, according to new data. [Photo: Meta has spent millions on a marketing blitz for Muse, plastering its fuzzy avatar across billboards and social media feeds.]

[16] RI joins growing list of states to sue TikTok
(cranstononline) Attorney General Peter Neronha is alleging in a new lawsuit that TikTok knowingly exploited Rhode Island’s youth for their time, attention and money by pitting them “against some of the most powerful and manipulative design features in the world.”

[17] A Japanese Journalist Who Loved Russia Is Now Being Held on Spy Charges
(nytimes.com) Colleagues describe Yuki Imai as a dedicated reporter with a deep affection for Russian culture and history. He was detained in October, separating him from his wife and daughter. [Photo: Yuki Imai in Japan in 2020.]

[18] Mascot gets ejected from game
(mlb) Mascots are Claude Hubert's life. For 20 years, he's been involved in the industry -- making costumes, directing acts, training newcomers and putting on the suit for Canadian sports teams like the Montreal Dragons and Montreal Machine. His face visibly lit up during a recent Zoom call when I asked

[19] What’s Next for Australia After Labor’s ‘Humiliating’ Defeat in Victoria?
(nytimes.com) The state of Victoria had been a leftist stronghold for decades. Voters’ distrust in major parties, fueled by cost-of-living pressures, delivered a tectonic shift. [Photo: Jess Wilson, leader of the Liberal Party, on election night in Melbourne last week.]

[20] Colorado State fires Mora for cause, citing 'intimidating, demeaning' conduct
(espn.com) Colorado State fired Jim Mora over concerns about his treatment of staff and interference with the medical care of players, allegations Mora denies.

[21] La. Gov. sees resolution in SEC-LSU standoff, vows not to get involved
(espn.com) Gov. Jeff Landry said he's confident that LSU and the SEC will find a solution to their ongoing standoff, but he does not plan to get involved in the process.

[22] Warren Buffett Wanted Most People Investing in Index Funds
(nytimes.com) Warren Buffett had a knack for buying stocks that outperformed market indexes. That doesn’t mean he wanted you to try to do the same thing. [Photo: Warren Buffett was often asked for investment advice. He made shrewd bets on stocks, but he regularly told people to invest in low-cost index funds.]

[23] The U.A.E. Quits Group Aiming to End Sudan’s War
(nytimes.com) The decision could strengthen a bid by a former top Emirati diplomat to become the next Secretary General of the United Nations. [Photo: Burnt vehicles and debris littered a street in a recently Khartoum, Sudan in 2025.]

[24] Warren Buffett’s Suits? They Were Made in China.
(nytimes.com) He traded in his pricey Italian suits for ones made from Dalian Dayang Trands, even convincing Bill Gates to give the brand a try. [Photo: During a trip to China, Buffett had been fitted by tailors from Dalian Dayang Trands, a mass apparel manufacturer founded by Li Guilian, and became hooked on the…

[25] Aiyuk 'grateful' to get his No. 11, leaves $1.1M payment for it unconfirmed
(espn.com) Brandon Aiyuk said he and Luke McCaffrey "worked out a great deal" so he could wear No. 11 with the Commanders, but didn't confirm or deny paying $1.1 million for it.

[26] E.P.A. Limits States’ Ability to Block Pipelines
(nytimes.com) The final rule would curtail a section of the Clean Water Act that some Democratic governors have used to restrict fossil fuel development. [Photo: A natural gas facility in Brooklyn, part of the Northeast Supply Enhancement pipeline, a multistate natural gas project whose permit was rejected under…

[27] Warren Buffett, Billionaire Investor of Berkshire Hathaway, Dies at 96
(nytimes.com) One of the richest men in the world, Mr. Buffett was admired by Main Street and Wall Street alike for his financial acumen and practical investment philosophies. [Photo: Warren Buffett, the board chairman and chief executive of Berkshire Hathaway, in 2013.]

[28] Pass rusher Miller staying in NFC East after Giants claim him off waivers
(espn.com) Pass rusher Von Miller was claimed off waivers by the Giants on Wednesday, a day after he was waived by the Cowboys.

[29] Flex at UBS tech conference: spin-off aims to lift margins
(investing_us, already running: mashups only) Flex at UBS tech conference: spin-off aims to lift margins

[30] Norway’s Governing Party Ousts Chair of Nobel Peace Prize Committee
(nytimes.com) The rare upheaval threatens to embroil the normally staid committee in politics and tarnish its reputation. [Photo: The chair of the Nobel Peace Prize Committee, Jørgen Watne Frydnes, announcing the winner of the prize in Oslo this year.]

[31] Eisenkot’s Ability to Oust Netanyahu May Rely on Two Rabbis
(nytimes.com) Gadi Eiskenkot’s bid to unseat Benjamin Netanyahu as prime minister could depend on striking a deal with an ultra-Orthodox Jewish party. [Photo: Gadi Eisenkot attends a session at the Knesset, Israel’s parliament, in Jerusalem, on Wednesday]

[32] Israel’s Eisenkot Poised to Form New Government Without Netanyahu
(nytimes.com) Gadi Eisenkot said he had struck coalition agreements with parties opposed to Prime Minister Benjamin Netanyahu. A vote and a transition of power could come within days. [Photo: Gadi Eisenkot in a meeting at Israel’s Parliament in Jerusalem on Monday. He has said he is “ready for the next and most i…

[33] LeBron keys 76ers' latest clutch-time win, says moment 'really calms my mind down'
(espn.com) After helping secure the 76ers' 13th clutch-time win -- this one by way of a double-digit comeback against the Grizzlies -- LeBron James acknowledged, "I love those clutch moments. It really calms my mind down because I've been in it so many times."

[34] Storm Pummels Southern California With Heavy Rain, Flooding and Mudflows: What to Know
(nytimes.com) The severe weather set off raging currents that swept through communities across the region. Damage assessments in the worst-hit areas could take days, officials said. [Photo: A worker tries to clear a drain in Agoura Hills, Calif., on Tuesday.]

[35] F.A.A. Oversight Failure Contributed to Ground Stop, Duffy Says
(nytimes.com) But the transportation secretary again blamed the contractor L3Harris for the incident, which led to widespread flight delays. [Photo: Transportation Secretary Sean Duffy’s appearance before a subcommittee of the Senate Commerce Committee was his first sworn testimony on Capitol Hill since the groun…

[36] Warren Buffett Had a Taste for Junk Food. So Did His Portfolio.
(nytimes.com) The billionaire investor, who died on Tuesday at 96, favored long-term holdings in strong brands with loyal customers, like himself. [Photo: Warren Buffett drinking Coca-Cola at a trade show in Omaha in 2014.]

[37] EXCLUSIVE: Karlie Kloss Joins Saisei as Creative Partner and Investor
(wwd) The American model and entrepreneur talks with WWD about her new role as the luxe lifestyle brand's creative partner and investor.

[38] The U.S. Is Trying to Keep the Strait of Hormuz Open. China Is Benefiting.
(nytimes.com) China’s imports of oil through the strait were higher than before the war. Oil flows to India and South Korea have also bounced back. [Photo: The aircraft carrier George Washington in the Arabian Sea in September. The United States began its tanker protection operation in May, in an effort to reopen…

[39] COMMENTARY: New prostate cancer testing guidelines are public health win
(newstribune) Middle-aged men, the American Cancer Society has a PSA on your PSA: You should get regularly tested for prostate cancer.

[40] The Ferocious Backlash Over Channel 4’s Huw Edwards Documentary
(nytimes.com) A film interviewing the former BBC News anchor Huw Edwards, two years after his conviction for viewing child abuse imagery, has provoked intense criticism and debate in Britain. [Photo: The former BBC News anchor Huw Edwards in 2024, after his sentencing at Westminster Magistrates’ Court in London.]

[41] She Was Expected to Die as a Toddler. She’s 13 Now.
(nytimes.com) Emma Larson was diagnosed with spinal muscular atrophy as a baby. A new drug came in time to save her life, but not early enough for her to be unaffected by the disease.

[42] Is the AR-15 too common to ban? This gun company says yes.
(nytimes.com) There are as many as 40 million AR-15-style rifles in the United States, according to one estimate.

[43] Why Kyle Cooke Is Shutting Down His Flowerboy Business: ‘Last Day’
(usmagazine) Kyle Cooke has revealed he is shutting down his non-alcoholic soda line, Flowerboy. “Today is the last day to buy Flowerboy. Hopefully it’s just see you later, not goodbye, but the ban on THC from hemp is going into effect,” the Summer House star, 44, confirmed via Instagram on Tuesday, December 1.…

[44] The Most Glaring Contradiction in Jensen Huang’s Interview With Congress
(nytimes.com) Lawmakers shared revelations from the Nvidia chief executive’s interview on Tuesday. The most notable was the lack of knowledge he professed about a key customer accused of smuggling its chips. [Photo: Jensen Huang leaving the U.S. Capitol on Tuesday after being interviewed by the House Foreign Affa…

[45] Dear Abby: Is it wrong to keep my secret relationship going when I want it to end?
(headtopics, already running: mashups only) Dear Abby advises a person who is thinking about ending their secret relationship.

[46] Afternoon Briefing: Aldermen seek to reject Mayor Brandon Johnson’s delivery package tax
(chicagotribune, already running: mashups only) Good afternoon, Chicago. Here’s what is happening today.

[47] With AI, the coding session never ends by itself
(devto) Coding used to end by itself. You hit a bug you could not solve. You waited for a review. You ran out of steam and closed the laptop. With AI tools none of that happens. There is always a next step, and the next step is always one prompt away. The numbers say I am not the only one LeadDev's Engineer…

[48] Florida coach cites 'culture,' 'standards' in decision to dismiss 3 players
(espn.com) Florida women's basketball coach Tammi Reiss defended her decision to dismiss three players, saying that "standards," "expectations" and "culture" were not upheld.

[49] Iran Is Hitting Ships and U.S. Drones as Hormuz Fighting Escalates
(nytimes.com) American officials have described the situation in the Strait of Hormuz as under control and have said little about the drone losses. [Photo: President Trump has yet to decide whether to restart major combat in Iran, though the possibility is being actively discussed, officials said.]

[50] Britney Spears Inspires New Zine Project Featuring Unreleased Archival Images, A-List Contributions
(hollywoodreporter) 'Britney: The Forever Zine,' conceived by Humberto Leon and launching with a merch line, features words by Paris Hilton, Sofia Coppola and Mel Ottenberg, images by Ellen von Unwerth and a note from Spears herself.

[51] White House Confirms Lutnick Will Testify, Reversing Earlier Refusal
(nytimes.com) The administration said Commerce Secretary Howard Lutnick would appear before the Senate Banking Committee, after lawmakers said earlier that he had refused. [Photo: Commerce Secretary Howard Lutnick had been expected to appear on Dec. 10 before the Senate Banking Committee to discuss U.S. chip expo…

[52] Israel Likely Committed War Crimes in Lebanon During War With Hezbollah, U.N. Investigation Says
(nytimes.com) A United Nations report suggests that in Israel’s conflict with the militant group Hezbollah, both sides may have acted unlawfully. Israel denounced the claims against it. [Photo: Rescuers searching the rubble of a building hit by an Israeli airstrike in Tyre, southern Lebanon, in June.]

[53] In Hard-Hit Ventura County, Thousand Oaks Gets More Than 10 Inches of Rain
(nytimes.com) Residents described seeing cars floating down roads. A man, 72, was missing after water and debris crashed through his hillside home. [Photo: A woman and her dog were rescued in Camarillo, Calif., on Tuesday by the Ventura County Sheriff Search and Rescue team.]

[54] RI Energy turns to state high court over profit limits
(cranstononline) After state utility regulators refused to let Rhode Island Energy increase its profit margin, the company has turned to the state Supreme Court.

[55] Millions of Trump Accounts for Children Are Unclaimed, but Are Already Collecting Money
(nytimes.com) Also known as 530A accounts, the savings vehicles for children have accumulated a total of $9 billion, according to the Trump administration. [Photo: The Trump administration recently automatically enrolled more than 60 million American children into Trump Accounts.]

[56] John Wayne’s Name Will Be Removed From Orange County Airport Over Racist Comments
(nytimes.com) Orange County, Calif., officials voted to remove the name of Mr. Wayne, the famed Western actor, because of racist comments he made in 1971. [Photo: Orange County supervisors voted unanimously in 1979 to name their airport after the actor John Wayne. The decision came a mere nine days after he died…

[57] Southern California Storm Threatens Flooding, Prompting L.A. Evacuation Warnings
(nytimes.com) Weather forecasters have issued one of their most intense rain warnings for Tuesday. [Photo: Light rain in Agoura Hills, Calif., on Monday. A larger storm is expected later in the day.]

[58] Colorado State fires AD Weber, saying he failed to address Mora's conduct
(espn.com) Colorado State fired athletic director John Weber for cause Wednesday after dismissing football coach Jim Mora the day before.

[59] As German Far Right Nears Power, Spy Chiefs Move to Shield National Secrets
(nytimes.com) With the far right close to ruling a German state for the first time since 1945, officials are making it harder for its leaders to obstruct investigations into extremism. [Photo: The Alternative for Germany, a far-right party, is edging close to power in the German state of Saxony-Anhalt.]

[60] A Mix of Sorrow, Anger and Cheer as Filipinos Watch Duterte’s Trial
(nytimes.com) Families of victims of Rodrigo Duterte’s so-called war on drugs in the Philippines have long waited for accountability. The former president is now being tried in The Hague. [Photo: Nanette Castillo holding a picture of her son, Aldrin, during a gathering in Malabon, the Philippines, to watch Rodrig…

[61] Ford Recalls 700,000 Vehicles Over Carbon Monoxide Safety Defect
(nytimes.com) A problem with some Escape and Bronco Sport vehicles can allow toxic exhaust fumes into cars and may be linked to two deaths. [Photo: Ford Motor is recalling certain Bronco Sport vehicles in which exhaust fumes can make their way into the car.]

[62] Asking Eric: Memoirist considers writing about incidents close family doesn’t know about
(eptrail, already running: mashups only) Asking Eric encourages a 75-year-old memoirist to share her painful past if it serves her story, suggesting she give family members a content heads-up beforehand. Plus, Eric advises a baseball fan to let go of resentment after an old friend…

[63] Nvidia Ignored Warning Signs as Chinese Chip Smuggling Fears Rose
(nytimes.com) The Silicon Valley A.I. chip maker favored business as usual over U.S. policies designed to limit China, according to an examination by The New York Times. [Photo: Jensen Huang, Nvidia’s chief executive, at a company conference in Washington last year. “There’s no evidence of any A.I. chip diversion…

[64] California Judge Likely to Rule Against Tesla in Racism Case
(nytimes.com) A judge indicated he was likely to find that the company tolerated abusive behavior and discrimination at its factory in the San Francisco Bay Area. [Photo: A Tesla factory in Fremont, Calif. In an initial ruling, a judge found that Tesla had tolerated a culture of pervasive racism at its factory an…

[65] With Trump Threatening More Tariffs, Canada Tries to Save an Auto Plant
(nytimes.com) Canada, the province of Ontario and a union are in talks with the car-maker Stellantis on reversing the plant sale and resuming production. [Photo: Heavy equipment outside the shuttered Stellantis Brampton Assembly Plant in Brampton, Ontario, last year.]

[66] Spirit Awards 2027 Nominations: ‘Your Mother Your Mother Your Mother’ Leads With 7 Noms, ‘Furious’ Tops TV With 5
(variety) “Your Mother Your Mother Your Mother,” starring Mahershala Ali and directed by Bassam Tariq, received a leading seven nominations at the Film Independent Spirit Awards, announced Wednesday by hosts Kate Berlant and John Early. Following closely behind in the film categories are “Queen at Sea” with s…

[67] Warren Buffett Didn’t Need His Name on a Building
(nytimes.com) He was one of the most munificent donors, but believed that you could give away your money without having to build a monument to yourself. [Photo: Warren Buffett, chairman of Berkshire Hathaway, gave away billions during his lifetime.]

[68] The Indiana Trucker Documenting Life as a Wife Under the Taliban
(nytimes.com) Alexandrah Sundouqah went to Afghanistan for love, and she uses her TikTok feed to show “good things” in a troubled country. Is she whitewashing the Taliban? [Photo: Alexandrah Sundouqah traveled to northern Afghanistan in early August to live with an Afghan man she met on Snapchat and married in 20…

[69] A Silver Tureen Sells for Nearly $16 Million, a Record, Christie’s Says
(nytimes.com) The sale price was more than double what the auction house had expected for the serving bowl, which was sculpted during the 1730s and weighs about 44 pounds. [Photo: The Meissonnier tureen at Christie’s in London last month. Its auction set a price record for a silver object.]

[70] Do Lemmings Really Jump Off Cliffs?
(slate_usa) The defamation of a cute Arctic rodent at the hands of Walt Disney and a popular videogame.

[71] An Inside Look At The Bengals' Game Of Inches: How Short Yardage Is "A Choice'
(bengals.com, already running: mashups only) It is late Monday afternoon, and Bengals defensive line coach Jerry Montgomery is looking at last Sunday’s piece de resistance. Fourth-and-one from the Saints 43 with 2:58 left in a first half the Bengals lead, 6-0, in a points-at-a-premium driving rain. But Montgomery isn’t looking to celebrate as…

[72] Netflix’s joke about the ‘size’ of Michelangelo’s David comes with a $445,000 fine
(nbcnews) A wisecrack about Michelangelo’s David and the size of the statue’s genitalia has proved costly for Netflix.

[73] U.S. Population to Shrink in 2026 From Reduced Immigration, Report Finds
(nytimes.com) The shift, though small, could have profound implications for the country’s self-image, economy and global standing if sustained in the years ahead. [Photo: Sheriff deputies from the Laramie County Sheriff’s Department, where officers are authorized to perform immigration arrests, during a traffic s…

[74] macos-14 runners retired November 2. A year-by-year pattern for macOS images.
(devto) Stop: your macOS 14 runner retired November 2. Don't wait. A workflow that still says runs-on: macos-14 has no image to run on. Nobody's fault, really. The workflow just doesn't run often enough to complain. The pattern Image Retired macos-12 December 3, 2024 macos-13 December 4, 2025 macos-14 Novem…

[75] Banged-up Lions sign 6-time All-Pro LB Wagner to practice squad
(espn.com) The Lions have signed six-time first-team All-Pro linebacker Bobby Wagner to their practice squad, the team announced Wednesday

[76] Lutnick Refuses to Testify Before Senate Committee Investigating Nvidia
(nytimes.com) The commerce secretary was supposed to appear before lawmakers about chip sales to China. [Photo: Commerce Secretary Howard Lutnick had been expected to appear on Dec. 10 before the Senate Banking Committee to discuss U.S. chip exports.]

[77] Michael Caine Dies at 93: Oscar-Winning Actor Appeared in More Than 100 Films
(nytimes.com) He rose from poverty to act in over 100 movies, like “Alfie,” “Hannah and Her Sisters” and three Batman pictures, and he won two Academy Awards. [Photo: Michael Caine in the 1982 film “Deathtrap.” Prolific and versatile, he appeared in more than 100 films over six decades.]

[78] Jensen Huang Surprises Audience With Appearance at Nvidia’s GTC Conference
(nytimes.com) In an interlude between meetings and testimony on Capitol Hill, Mr. Huang spoke about his company’s products, just like old times. [Photo: Nvidia’s Jensen Huang walked onstage at the GTC conference to applause and roars from the audience of about 500 people Wednesday.]

Pick the 21 stories to assign, up to 5 of them mashups.
~~~~
