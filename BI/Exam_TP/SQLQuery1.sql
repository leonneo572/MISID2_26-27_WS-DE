CREATE TABLE DimTrancheAge (
    IdTranchhe INT IDENTITY(1,1) PRIMARY KEY,
    BorneInf INT NOT NULL,
    BorneSup INT NOT NULL
);

CREATE TABLE DimProfession (
    IdProfession INT IDENTITY(1,1) PRIMARY KEY,
    Profession VARCHAR (200) NOT NULL
);

CREATE TABLE DimCity (
    IdCity INT IDENTITY(1,1) PRIMARY KEY,
    City VARCHAR (200) NOT NULL
);


CREATE TABLE FaitDepression (
    IdProfession INT NOT NULL,
    IdCity       INT NOT NULL,
    IdTrancheAge INT NOT NULL,
    nb_depression INT NOT NULL,
    CONSTRAINT PK_FaitDepression PRIMARY KEY (IdProfession, IdCity, IdTrancheAge),
    CONSTRAINT FK_Fait_Profession FOREIGN KEY (IdProfession) REFERENCES DimProfession(IdProfession),
    CONSTRAINT FK_Fait_City       FOREIGN KEY (IdCity)       REFERENCES DimCity(IdCity),
    CONSTRAINT FK_Fait_Tranche    FOREIGN KEY (IdTrancheAge) REFERENCES DimTrancheAge(IdTranche)
);