db.marriage.insertOne({num_cont:1, 
						date_cont:'10/10/2020', 
						date_fin:null, 
						cin_h:1, 
						nom_h:'Ben Ali', 
						prenom_h:'Zine',
						cin_f:2, 
						nom_f:'Trabelsi', 
						prenom_f:'Leila'})
						
db.marriage.insertOne({num_cont:2, 
						date_cont:'11/11/2021', 
						date_fin:null, 
						cin_h:1, 
						nom_h:'Ben Ali', 
						prenom_h:'Zine',
						cin_f:3, 
						nom_f:'Kefi', 
						prenom_f:'Saoussen'})
						
db.marriage.insertOne({num_cont:3, 
						date_cont:'09/09/2019', 
						date_fin:null, 
						cin_h:4, 
						nom_h:'Ben Salah', 
						prenom_h:'Samir',
						cin_f:6, 
						nom_f:'Bahri', 
						prenom_f:'Souad'})
						
db.marriage.insertOne({num_cont:4, 
						date_cont:'08/08/2018', 
						date_fin:null, 
						cin_h:5, 
						nom_h:'Ben Ahmad', 
						prenom_h:'Ahmad',
						cin_f:7, 
						nom_f:'Ben Mbarek', 
						prenom_f:'Mbarka'})
						

-- Toutes les femmes de Ben Ali Zine												
db.marriage.find({$and:[{nom_h:'Ben Ali'},{prenom_h:'Zine'}]},{nom_f:1, prenom_f:1}).pretty()

-- Le nombre de contrats signés par Kefi Saoussen
db.marriage.find({$and:[{nom_f:'Kefi'}, {prenom_f:'Saoussen'}]}).count()				

-- Le nombre de contrats par homme dans l'ordre décroissant
db.marriage.aggregate(
[
  {
    $group: {
      _id: "$cin_h",
      nbr_cont: { $sum: 1 }
    }
  },
  {$sort: {nbr_cont :- 1}}
]
)
						
db.marriage.aggregate(
[
  {
    $group: {
      _id: "$cin_h",
      nom: { $first: "$nom_h" },
      prenom: { $first: "$prenom_h" },
      nbr_cont: { $sum: 1 }
    }
  },
  {$sort: {nbr_cont :- 1}}
]
)